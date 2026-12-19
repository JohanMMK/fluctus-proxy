// ═══════════════════════════════════════════════════════════════════════════════════════════════
//  ewb.js v1.0.0 (16-11-2026) — ENERGIEWEERBERICHT: dagelijkse video voor bedrijven (Energie-Compas)
//
//  v1.1.0 AVONDEDITIE — zondag t.e.m. vrijdag (Europe/Brussels):
//    17:00  dagrapport (vroeger 06:15): Elia (mix, grens, wind/zon-prognose), day-ahead BE, weer, gas
//           → script volgens vast format (weer · prijzen · net · actie · week · CTA), check van gisteren
//           → video 1080×1350 (stills per zin via Chromium + ffmpeg), optioneel AI-voice-over (vermeld)
//           → opslag Supabase Storage (bucket «ewb», publiek)
//    direct daarna: controlemail (vetomail) met «Tegenhouden»-knop naar EWB_REVIEW_TO (of AUDIT_MAIL_TO)
//    18:50  publicatie, tenzij tegengehouden: website-pagina (GET /api/ewb/vandaag), Brevo-campagne naar de
//           lijst «Energieweerbericht»; LinkedIn (persoonlijk profiel) de volgende ochtend om 07:30.
//    Inhoud: vanavond + de volledige volgende dag (day-ahead ± 13u gepubliceerd), daarna 5 dagen vooruitzicht.
//
//  ENV
//    EWB_MODE            uit | test (standaard: enkel genereren + vetomail, niets publiek) | aan
//    EWB_REVIEW_TO       ontvanger(s) vetomail, komma-gescheiden (default AUDIT_MAIL_TO)
//    EWB_SECRET          sleutel voor ondertekende links (default afgeleid van SUPABASE_SERVICE_ROLE_KEY)
//    EWB_PUBLIC_BASE     publieke pagina (default https://www.energie-compas.eu/energieweerbericht)
//    TTS_PROVIDER        openai | elevenlabs | (leeg = geen stem, enkel ondertitels)
//    OPENAI_API_KEY / OPENAI_TTS_VOICE (default «cedar»)  ·  ELEVENLABS_API_KEY / ELEVENLABS_VOICE_ID
//    OPEN_METEO_KEY      commerciële Open-Meteo-sleutel (gratis API = niet-commercieel gebruik!)
//    LINKEDIN_CLIENT_ID / LINKEDIN_CLIENT_SECRET / LINKEDIN_VERSION (default 202510)
//    BREVO_API_KEY / BREVO_SENDER (bestaand)  ·  SUPABASE_URL / SUPABASE_SERVICE_ROLE_KEY (bestaand)
//
//  Bronnen in beeld vermeld: Elia Open Data · ENTSO-E/Energy-Charts (day-ahead) · Open-Meteo · GIE AGSI+ ·
//  TTF via Yahoo Finance (onofficieel). Geen muziek.
// ═══════════════════════════════════════════════════════════════════════════════════════════════
'use strict';
const crypto = require('crypto');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { execFile } = require('child_process');

const EWB_VERSIE = '1.18.0'; // 1.18.0 (Johan 19-12): rondleiding «Van bezoek tot Compas» (UITLEG.ecswerking_1..6, uitleg-ecs-werking.js) — zes delen voor het installateursteam (overzicht, Energie-Bezoek, Compas ontwerp/offerte/rapporten, catalogus), echte schermen geanonimiseerd zonder merken, prijzen en marges onscherp; elk deel opent met een hoofdstukkaart en sluit met «in het kort»; U.sting/U.jingle = false voor vervolgdelen. POST /api/uitleg/ecswerking_N/maak. 1.17.0 (Johan 18-12): UITLEG.energiecompas_de — uitlegvideo «Energie-Compas» in het Duits (uitleg-ec-tr.js 1.1.0, stem docu_de, sting «Erklärung»). 1.16.0 (Johan 11-12): UITLEG.leadgenvrij — «De Lead Generator» zonder partnernamen (voor externe partners en verkopers), ewb/uitleg/leadgenvrij.mp4. 1.15.0 (Johan 08-12): handleiding «Van locatie tot afspraak» (UITLEG.prospect, uitleg-prospect.js) — Lead Generator 1.24: MS-cabine, Street View, luchtfoto + PV, verrijken, bedrijven in de buurt + KBO, prospect, bellen, rechtspersoon, site, wat we bouwen, gesprek + actie voor Jan. POST /api/uitleg/prospect/maak. // 1.14.1: uitlegvideo boven de opslaglimiet → opnieuw coderen op doelbitrate (UITLEG_MAX_MB, standaard 45). 1.14.0 (Johan 03-12): «Energie-Compas» ook in het Frans en Engels (energiecompas_fr / energiecompas_en: vertaallaag uitleg-i18n.js + woordenboek uitleg-ec-tr.js, Franse/Engelse voice-over, ASR in de taal van de video); stap 3 = afrekening op drie manieren (boekhouder, foto, klant mailt factuur/profiel). 1.13.0 (Johan 01-12): «Energie-Compas» — Start-tab in het Energie-Bezoek (projecten, zoeken, Bezoek/Compas), eigen app via het tandwiel (logo = icoon, richtlijnen, iPhone/Android op het beginscherm), meer Energie-Compas: interactief rooster met acht KPI's, drie voorspelbare waarden (zelfconsumptie, piekmanagement, arbitrage spotmarkt) + onbalans als extra winst, documenten (A4, vier cruciale antwoorden, energierapport, profielanalyse, bankdossier, investeringsaftrek); slot: QR/link voor iPhone of smartphone. // 1.12.0 (Johan 01-12): «Energie-Compas» stap 1 noemt wat er in de Lead Generator klaarstaat: 39.675 bedrijfsparkings in 565 gemeenten, 21.168 MS-cabines met restcapaciteit (Vlaanderen), 13.243 locaties in de doelgroeplagen (scholen, zorg, sportclubs, opdrachtencentrale). // 1.11.0 (Johan 01-12): uitlegvideo «Energie-Compas» eindigt op de Energie-Bezoek-link (www.energie-compas.eu/bezoek, klikbaar als link in /api/uitleg/energiecompas + QR in beeld) i.p.v. de WhatsApp-demo; WhatsApp enkel nog voor de berichten aan de adviseur. // 1.10.0 (Johan 01-12 avond): uitlegvideo «Energie-Compas» herschikt als WHY → WHAT (drie begeleiders × drie invalshoeken) → HOW (de flow in zes stappen, daarna elke stap met schermen: Lead Generator, Energie-Bezoek, afrekening, Energie-Compas factuur/ontwerp/rooster, offerte en realisatie onder toezicht) → BRANDING → ONS GELOOF (relevant blijven; convenience, extreme CX, value before reward); nieuwe EC-schermen ec-img/uitleg-eb/ec-0N-* (demo); communities-scène weg (nog niet gebouwd). // // 1.9.0 (Johan 01-12 namiddag): ÉÉN UITLEGVIDEO IN DELEN «Energie-Compas: van lead tot uitvoerbare offerte» (UITLEG.energiecompas, uitleg-ec.js): 0 Energie-Compas (B2C/B2B, elektrificatie, lagere en stabielere €/MWh en €/km, eerste stap klein) · 1 Lead Generator (+ communities die hun ledendata koppelen) · 2 het bezoek: drie adviseurs × drie invalshoeken (eigen productie, e-mobility, flex/batterij) in Energie-Bezoek · 3 één factuur → profiel, ontwerp, uitvoerbare offerte, uitvoering door een EPC onder toezicht · conclusie (minimale frictie, relevante touchpoints, convenient, simple makes volume) + no cure no pay, white label. POST /api/uitleg/energiecompas/maak. // // 1.8.0 (Johan 01-12): de drie uitlegvideo's in het perspectief ENERGIE-BEZOEK — flows = «Van bezoek naar ontwerp», partners = «Eén app, twee sporen» (energieverkopers + verkopers laadoplossingen), leadgen loopt verder via Energie-Bezoek naar Energie-Compas; schermafbeeldingen van de smartphone-app (fluctus-web ec-img/uitleg-eb, demo) in een gsm-kader (uitleg-eb.js); bewijzen stabiliteit en/of €/MWh en/of km-kost; implementatie en exploitatie met ECS Power, EME, Voltmaster, Elindus. // // 1.7.0 (Johan 28-11): UITLEGVIDEO «De Lead Generator» (UITLEG.leadgen, uitleg-leadgen.js) — schermafbeeldingen van de live app (fluctus-web ec-img/uitleg-leadgen, gemaskeerd) in een browserkader + spreektekst; POST /api/uitleg/leadgen/maak. // // 1.6.1: «Drie deuren, twee sporen» — korte slotzinnen («De klant ziet…», «Je verkoopt het niet», «Samen sneller») werden door de stem weggelaten (ASR) → aan de vorige zin geplakt. // 1.6.0 (Johan 28-11): UITLEGVIDEO «Drie deuren, twee sporen» (UITLEG.partners, uitleg-partners.js) — samenwerking installateur × energie-adviseur Elindus: drie deuren, twee belsters, leadkanalen Elindus-profiel (vóór de call) · mail (vóór/na) · WhatsApp (tijdens), bezoek per vak, EME/Voltmaster naar bindende offerte. POST /api/uitleg/partners/maak. // 1.5.1: stem «docu» las de slotzin uit de instructie voor in andere blokken → instructie zonder voorbeeldzinnen («lees uitsluitend de tekst»); stemcontrole: «Energiekompas» = «Energie-Compas». // 1.5.0 (Johan 28-11): UITLEGVIDEO «Van factuur naar groeipad» (UITLEG.flows) — eigen beelden (campagnefoto + infografiek, uitleg-flows.js) i.p.v. schermafbeeldingen van een app; langzame zoom per beeld; stem «docu» (UITLEG_STEM_FLOWS, tempo UITLEG_TEMPO_FLOWS, standaard 1.05); cijfers = laadcheck van de KMO-demofactuur; eindbeeld «Start met een demo» + QR naar WhatsApp. POST /api/uitleg/flows/maak. // 1.4.1 (19-11): opnieuw genereren (force) na publicatie behoudt gepubliceerd/publicatie/LinkedIn-velden — anders publiceerde de klok de aflevering opnieuw (tweede mail naar de lijst) en postte LinkedIn opnieuw. // 1.4.0 (Johan 19-11): UNSPLASH-VERMELDING volgens de API-richtlijnen — «Foto van <fotograaf> op Unsplash» met links (utm_source=energie_compas&utm_medium=referral) naar het profiel van de fotograaf en naar Unsplash: in de dagrecord (dag.fotos), /api/ewb/vandaag (fotos), de mail en de LinkedIn-tekst; in de video «Foto: <naam> op Unsplash». // 1.3.3: controlemail — poster en «Bekijk de video» openen de voorvertoning van die aflevering (?d=…&preview=1&s=…) i.p.v. de publieke pagina (daar stond vóór publicatie / in proefmodus nog niets) // 1.3.2: stemcontrole negeert accenten (vóór = voor), «een» blijft lidwoord // 1.3.1: «Het voorbije etmaal» → «De voorbije 24 uur» (stemcontrole vond onduidelijke uitspraak); afkortingen in de transcriptie (mm, GW, …) genormaliseerd // 1.3.0: automatische stemcontrole (ASR): elke stemopname uitgeschreven en woord voor woord vergeleken met de tekst; resultaat in de vetomail, in /run en bij uitlegvideo's (mail «uitlegvideo klaar») // 1.2.2: uitlegvideo opent met het bewegende kompas + begintune en een gesproken aankondiging // 1.2.1: uitlegvideo energiemarkt + scène «evolutie terugverdientijd over 4 jaar» // 1.2.0: uitlegvideo energiemarkt-app door de server (screenshots live app + stem), GET /api/uitleg/:app, POST /api/uitleg/:app/maak; /api/ewb/vandaag toont managers ook de proefaflevering // 1.1.1: spotprijs (geel, eigen schaal) in de productiemixgrafiek // 1.1.0: AVONDEDITIE 18u50 (zo–vr; genereren 17:00, LinkedIn volgende ochtend 7u30), inhoud over de volgende dag, groeten met «energiedag» // 1.0.15: reden voor duurdere dag uit de cijfers van díe dag (wind/zon/kou); «vrieskou» enkel bij max ≤ 0 °C // 1.0.14: eindbeeld gesproken «Vraag een analyse op maat.» + wisselende groet (energieke dag; vrijdag weekend) // 1.0.13: stem genormaliseerd op -16 LUFS, jingle op 45 % (EWB_JINGLE_VOLUME) // 1.0.12: openingsanimatie kompas + eigen jingle (assets/ewb-begin.mp3, ewb-einde.mp3; EWB_JINGLE=uit schakelt uit), spreektekst ingekort (zelfde tempo): zon/wind-cijfers, goedkope uren in prijsblok, gasopslag/import/check gisteren enkel als opvallend, kortere besparings- en weekzin, eindbeeld 5 s // 1.0.11: QR onder de foto (niet meer over het gezicht), mixlegende = getekende reeksen (wind gegroepeerd, biomassa, overig) // 1.0.10: besparing als % energiekost per km (4 goedkoopste vs 4 duurste komende uren) // 1.0.9: kortere actie- en CTA-zinnen, tempo 1.22 // 1.0.8: actie als vraag-zin, besparing per 100 km, QR-code met klaargezette mail // 1.0.7: beeld wisselt per deel (weer · thema · advies · campagnefoto bij de CTA) // 1.0.6: adviezen over de komende uren (incl. morgen indien bekend), verleden gedimd; drie stemmen (presentator/adviseur/afsluiter) // 1.0.5: gasprijs sinds 1/1/2024 (IMF/FRED maandgemiddelde + eigen TTF-log) in beeld en tekst // 1.0.4: verhaal van de dag → thematisch sfeerbeeld (Unsplash) achter het blok Net en markt // 1.0.3: tempo 1.15, check van gisteren enkel bij een foute verwachting // 1.0.2: stem per blok + warmere instructies (stem marin), eindbeeld met adres (niet uitgesproken), weerbeeld als achtergrond // 1.0.1: spreektekst «2 uur», atempo 1.15 (EWB_TEMPO), kortere zinnen — doel 60–90 s
const TZ = 'Europe/Brussels';
const W = 1080, H = 1350, FPS = 30;
const CTA_MAIL = 'dossier@energie-compas.eu';
const LOGO = 'https://app.energie-compas.eu/apps/ec-logo-dark.png';
// v1.0.8: QR-code / mailknop met klaargezette mail (onderwerp + korte vraag + EV-plannen + plaats voor de factuur)
const MAIL_ONDERWERP = 'Graag een analyse op maat';
const MAIL_BODY = 'Graag een analyse van onze aansluiting en besparingsmogelijkheden.\n\nPlannen voor elektrische voertuigen?\nAantal: \nType (personenwagen/bestelwagen/vrachtwagen): \n\nOnze energiefactuur (PDF) zit in bijlage.\n';
const MAILTO = `mailto:${CTA_MAIL}?subject=${encodeURIComponent(MAIL_ONDERWERP)}&body=${encodeURIComponent(MAIL_BODY)}`;

module.exports = function mountEwb(app, opt = {}) {
  const SB = (process.env.SUPABASE_URL || '').replace(/\/$/, '');
  const SBK = process.env.SUPABASE_SERVICE_ROLE_KEY || '';
  const MODE = () => (process.env.EWB_MODE || 'test').toLowerCase();
  const SECRET = process.env.EWB_SECRET || crypto.createHash('sha256').update('ewb|' + SBK).digest('hex');
  const PORT = process.env.PORT || 3000;
  const SELF = `http://127.0.0.1:${PORT}`;
  const API_BASE = process.env.EWB_API_BASE || 'https://lucid-amazement-production.up.railway.app';
  const PUBLIC_BASE = process.env.EWB_PUBLIC_BASE || 'https://www.energie-compas.eu/energieweerbericht';
  const log = (...a) => console.log('[ewb]', ...a);

  // ── tijd ───────────────────────────────────────────────────────────────────────────────────
  function brussel(d = new Date()) {
    const p = Object.fromEntries(new Intl.DateTimeFormat('en-GB', { timeZone: TZ, year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', weekday: 'short', hour12: false })
      .formatToParts(d).map(x => [x.type, x.value]));
    return { datum: `${p.year}-${p.month}-${p.day}`, uur: Number(p.hour) % 24, min: Number(p.minute), wd: p.weekday };
  }
  const WD = ['zondag', 'maandag', 'dinsdag', 'woensdag', 'donderdag', 'vrijdag', 'zaterdag'];
  const MND = ['januari', 'februari', 'maart', 'april', 'mei', 'juni', 'juli', 'augustus', 'september', 'oktober', 'november', 'december'];
  function dagNaam(datum) { const d = new Date(datum + 'T12:00:00Z'); return WD[d.getUTCDay()]; }
  function datumLang(datum) { const d = new Date(datum + 'T12:00:00Z'); return `${WD[d.getUTCDay()]} ${d.getUTCDate()} ${MND[d.getUTCMonth()]}`; }
  function plusDag(datum, n) { const d = new Date(datum + 'T12:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); }
  function lokaalUur(isoUtc) { // → {datum, uur} in Brussel
    const b = brussel(new Date(isoUtc)); return { datum: b.datum, uur: b.uur };
  }
  const nl1 = x => (Math.round(x * 10) / 10).toFixed(1).replace('.', ',');
  const nl0 = x => String(Math.round(x));
  const esc = s => String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  const sign = s => crypto.createHmac('sha256', SECRET).update(String(s)).digest('hex').slice(0, 32);

  // ── Supabase Storage ───────────────────────────────────────────────────────────────────────
  const sbH = (extra = {}) => ({ apikey: SBK, Authorization: `Bearer ${SBK}`, ...extra });
  let _buckets = false;
  async function zorgBuckets() {
    if (_buckets) return;
    for (const [id, pub] of [['ewb', true], ['ewb-priv', false]]) {
      const r = await fetch(`${SB}/storage/v1/bucket`, { method: 'POST', headers: sbH({ 'content-type': 'application/json' }), body: JSON.stringify({ id, name: id, public: pub }) });
      if (!r.ok && r.status !== 409 && r.status !== 400) log('bucket', id, r.status, await r.text().catch(() => ''));
    }
    _buckets = true;
  }
  async function sbPut(bucket, p, body, type) {
    await zorgBuckets();
    const r = await fetch(`${SB}/storage/v1/object/${bucket}/${p}`, { method: 'POST', headers: sbH({ 'content-type': type, 'x-upsert': 'true', 'cache-control': 'max-age=300' }), body });
    if (!r.ok) throw new Error(`storage put ${p}: ${r.status} ${await r.text().catch(() => '')}`);
  }
  async function sbGetJson(bucket, p) {
    const r = await fetch(`${SB}/storage/v1/object/${bucket === 'ewb' ? 'public/' : ''}${bucket}/${p}`, { headers: sbH() });
    if (!r.ok) return null;
    return r.json().catch(() => null);
  }
  const publiekeUrl = p => `${SB}/storage/v1/object/public/ewb/${p}`;

  let _state = null;
  async function state() {
    if (_state) return _state;
    _state = (await sbGetJson('ewb-priv', 'state.json')) || {};
    _state.dagen = _state.dagen || {};
    return _state;
  }
  async function bewaarState() { await sbPut('ewb-priv', 'state.json', JSON.stringify(_state), 'application/json'); }

  // ── data ───────────────────────────────────────────────────────────────────────────────────
  async function jget(url, opt) { const r = await fetch(url, opt); if (!r.ok) throw new Error(`${url.split('?')[0]} HTTP ${r.status}`); return r.json(); }
  const ELIA = 'https://opendata.elia.be/api/explore/v2.1/catalog/datasets/';
  async function eliaExport(ds, where, select) {
    return jget(`${ELIA}${ds}/exports/json?where=${encodeURIComponent(where)}&select=${encodeURIComponent(select)}&timezone=UTC`);
  }

  // v1.0.5: gasprijs sinds 1/1/2024 — maandgemiddelde EU-gasprijs (IMF via FRED, gebaseerd op TTF, USD/MMBtu)
  //   omgerekend naar €/MWh met de maandkoers USD/EUR (FRED DEXUSEU). FRED loopt ± 2 maanden achter; de maanden
  //   daarna komen uit de eigen dagelijkse TTF-log (state.ttf). Cache 24 u.
  let _gasHist = null;
  async function gasHistoriek() {
    if (_gasHist && Date.now() - _gasHist.t < 864e5) return _gasHist.d;
    const csv = async id => (await (await fetch(`https://fred.stlouisfed.org/graph/fredgraph.csv?id=${id}&cosd=2024-01-01&fq=Monthly&fam=avg`)).text()).trim().split('\n').slice(1).map(x => x.split(','));
    const gas = await csv('PNGASEUUSDM'), fxr = await csv('DEXUSEU');
    const fx = Object.fromEntries(fxr.filter(r => r[1] && r[1] !== '.').map(r => [r[0].slice(0, 7), +r[1]]));
    const fxLaatst = Object.values(fx).slice(-1)[0];
    const d = gas.filter(r => r[1] && r[1] !== '.').map(r => { const m = r[0].slice(0, 7), k = fx[m] || fxLaatst; return { m, v: Math.round(+r[1] / 0.293071 / k * 10) / 10, bron: 'imf' }; });
    if (d.length) _gasHist = { t: Date.now(), d };
    return d;
  }

  async function haalData(datum) {
    const fouten = [];
    const d = { datum, gisteren: plusDag(datum, -1), morgen: plusDag(datum, 1) };
    // 1) productiemix + grens (eigen endpoint, uurdata UTC)
    try { d.mix = await jget(`${SELF}/energiemix?from=${plusDag(datum, -3)}&to=${datum}`); } catch (e) { fouten.push('mix: ' + e.message); }
    // 2) gas
    try { d.gas = await jget(`${SELF}/gas-context`); } catch (e) { fouten.push('gas: ' + e.message); }
    // 3) day-ahead BE (Energy-Charts, ENTSO-E-data, CC BY 4.0) — gisteren t.e.m. morgen, lokale uren
    try {
      const j = await jget(`https://api.energy-charts.info/price?bzn=BE&start=${plusDag(datum, -2)}T00:00%2B01:00&end=${plusDag(datum, 1)}T23:59%2B01:00`);
      const per = {};
      j.unix_seconds.forEach((u, i) => { const v = j.price[i]; if (v == null) return; const l = lokaalUur(new Date(u * 1000).toISOString()); const k = l.datum + 'T' + String(l.uur).padStart(2, '0'); (per[k] = per[k] || []).push(v); });
      d.prijs = {}; for (const k in per) d.prijs[k] = per[k].reduce((a, b) => a + b, 0) / per[k].length;
    } catch (e) { fouten.push('prijs: ' + e.message); }
    // 4) wind- en zonprognose (Elia near real-time), per lokale dag + per uur
    try {
      const van = new Date(Date.parse(datum + 'T00:00:00Z') - 2 * 3600e3).toISOString().slice(0, 16);
      const tot = plusDag(datum, 9);
      const w = await eliaExport('ods086', `datetime>="${van}" and datetime<"${tot}"`, 'datetime,mostrecentforecast,weekaheadconfidence10,weekaheadconfidence90');
      let s = await eliaExport('ods210', `datetime>="${van}" and datetime<"${tot}" and region="Belgium" and gridconnectiontype="Total"`, 'datetime,mostrecentforecast');
      if (!s.length) s = await eliaExport('ods210', `datetime>="${van}" and datetime<"${tot}" and region="Belgium"`, 'datetime,mostrecentforecast');
      const somKw = rows => { const q = {}; for (const r of rows) { const t = r.datetime.slice(0, 16); q[t] = (q[t] || 0) + (r.mostrecentforecast || 0); } return q; };
      const perUur = q => { const h = {}; for (const t in q) { const l = lokaalUur(t + ':00Z'); const k = l.datum + 'T' + String(l.uur).padStart(2, '0'); (h[k] = h[k] || []).push(q[t]); } const o = {}; for (const k in h) o[k] = h[k].reduce((a, b) => a + b, 0) / h[k].length; return o; };
      d.windU = perUur(somKw(w)); d.zonU = perUur(somKw(s));
    } catch (e) { fouten.push('prognose: ' + e.message); }
    try { d.gasHist = await gasHistoriek(); } catch (e) { fouten.push('gashistoriek: ' + e.message); }
    // 5) weer (Open-Meteo; commercieel gebruik → OPEN_METEO_KEY)
    try {
      const key = process.env.OPEN_METEO_KEY;
      const host = key ? 'https://customer-api.open-meteo.com' : 'https://api.open-meteo.com';
      const j = await jget(`${host}/v1/forecast?latitude=50.85&longitude=4.35&daily=temperature_2m_max,temperature_2m_min,precipitation_sum,sunshine_duration,wind_speed_10m_max,weather_code&past_days=1&forecast_days=8&timezone=Europe%2FBrussels${key ? '&apikey=' + encodeURIComponent(key) : ''}`);
      d.weer = j.daily.time.map((t, i) => ({ datum: t, tmin: j.daily.temperature_2m_min[i], tmax: j.daily.temperature_2m_max[i], regen: j.daily.precipitation_sum[i], zonuren: j.daily.sunshine_duration[i] / 3600, windmax: j.daily.wind_speed_10m_max[i], code: j.daily.weather_code[i] }));
    } catch (e) { fouten.push('weer: ' + e.message); }
    d.fouten = fouten;
    return d;
  }

  // ── analyse ────────────────────────────────────────────────────────────────────────────────
  function dagPrijzen(d, datum) { const a = []; for (let h = 0; h < 24; h++) { const v = d.prijs && d.prijs[datum + 'T' + String(h).padStart(2, '0')]; a.push(v == null ? null : v); } return a; }
  function gem(a) { const v = a.filter(x => x != null); return v.length ? v.reduce((x, y) => x + y, 0) / v.length : null; }
  function blok(a, len, goedkoop, van = 0, tot = 24) {
    let best = null;
    for (let h = van; h + len <= tot; h++) { const s = a.slice(h, h + len); if (s.some(x => x == null)) continue; const g = gem(s); if (best == null || (goedkoop ? g < best.g : g > best.g)) best = { van: h, tot: h + len, g }; }
    return best;
  }
  function dagGem(map, datum) { const v = []; for (let h = 0; h < 24; h++) { const x = map && map[datum + 'T' + String(h).padStart(2, '0')]; if (x != null) v.push(x); } return v.length ? { gem: v.reduce((a, b) => a + b, 0) / v.length, som: v.reduce((a, b) => a + b, 0), n: v.length } : null; }
  const uu = h => `${h % 24}u`;
  // v1.0.6: blokken lopen over vandaag + (indien bekend) morgen: index 0–23 = vandaag, 24–47 = morgen
  let DOELNAAM = 'morgen'; // v1.1.0: gezet in analyse() = dagnaam van de doeldag (bv. «dinsdag»)
  const dagPre = i => i >= 24 ? DOELNAAM + ' ' : (i % 24 >= 18 ? 'vanavond ' : (i < 24 ? 'vandaag ' : ''));
  const tb = b => `${dagPre(b.van)}tussen ${b.van % 24}u en ${b.tot % 24 === 0 ? 'middernacht' : (b.tot % 24) + 'u'}`; // gesproken/ondertitel
  const kort = b => `${b.van >= 24 ? DOELNAAM.slice(0, 2) + ' ' : 'vanavond '}${b.van % 24}u–${b.tot % 24 === 0 ? 24 : b.tot % 24}u`;
  const tbZonder = (b, ref) => (ref && (b.van >= 24) === (ref.van >= 24)) ? `tussen ${b.van % 24}u en ${b.tot % 24 === 0 ? 'middernacht' : (b.tot % 24) + 'u'}` : tb(b);      // in beeld
  const voor = i => `${uu(i)}${i >= 24 ? ' ' + DOELNAAM : (i % 24 >= 18 ? ' vanavond' : '')}`;
  const inB = (b, i) => b && i >= b.van && i < b.tot;

  function analyse(d, vorige) {
    const A = { datum: d.datum, doel: d.morgen, editie: 'avond' }; DOELNAAM = dagNaam(d.morgen);
    // prijzen
    A.pVandaag = dagPrijzen(d, d.datum); A.pGisteren = dagPrijzen(d, d.gisteren); A.pMorgen = dagPrijzen(d, d.morgen);
    A.morgenBekend = A.pMorgen.filter(x => x != null).length >= 20;
    A.gemV = gem(A.pVandaag); A.gemG = gem(A.pGisteren); A.gemM = A.morgenBekend ? gem(A.pMorgen) : null;
    // v1.0.6: adviezen enkel over de uren die nog KOMEN (om 7u30 is de nacht van vandaag voorbij); zijn de
    //   prijzen van morgen al bekend, dan lopen de blokken door tot morgenavond.
    const nu = brussel(); A.start = nu.datum === d.datum ? nu.uur + 1 : nu.datum > d.datum ? 24 : 0;
    A.reeks = A.pVandaag.concat(A.morgenBekend ? A.pMorgen : []);
    const blokR = (len, goedkoop, uren) => {
      let best = null;
      for (let i = A.start; i + len <= A.reeks.length; i++) {
        const sl = A.reeks.slice(i, i + len); if (sl.some(x => x == null)) continue;
        if (uren && ![...Array(len).keys()].every(k => uren((i + k) % 24))) continue;
        const g = gem(sl); if (best == null || (goedkoop ? g < best.g : g > best.g)) best = { van: i, tot: i + len, g };
      }
      return best;
    };
    A.goedkoop = blokR(3, true, h => h >= 7 && h < 21);        // overdag (werkuren)
    A.nacht = blokR(3, true, null);                            // goedkoopst, eender wanneer
    if (A.nacht && A.goedkoop && (A.nacht.van === A.goedkoop.van || A.nacht.g >= A.goedkoop.g - 15)) A.nacht = null;
    A.duur = blokR(3, false, h => h >= 6 && h < 23);
    A.negatief = A.reeks.map((v, i) => i >= A.start && v != null && v < 0 ? i : null).filter(x => x != null);
    A.gemKomend = gem(A.reeks.slice(A.start));
    A.minV = Math.min(...A.pVandaag.filter(x => x != null)); A.maxV = Math.max(...A.pVandaag.filter(x => x != null));
    // wind/zon
    A.windV = dagGem(d.windU, d.datum); A.windM = dagGem(d.windU, d.morgen); A.zonV = dagGem(d.zonU, d.datum); A.zonM = dagGem(d.zonU, d.morgen);
    // weer
    const wd = k => (d.weer || []).find(x => x.datum === k);
    A.weerV = wd(d.datum); A.weerM = wd(d.morgen);
    // week (vanaf morgen, 5 werkdagen-achtige dagen = 5 kalenderdagen)
    A.week = [];
    for (let i = 2; i <= 6; i++) { // v1.1.0: de dagen NA de doeldag
      const k = plusDag(d.datum, i); const w = wd(k) || {};
      const wi = dagGem(d.windU, k), zo = dagGem(d.zonU, k);
      A.week.push({ datum: k, dag: dagNaam(k).slice(0, 2), tmin: w.tmin, tmax: w.tmax, regen: w.regen, zonuren: w.zonuren, windGw: wi ? wi.gem / 1000 : null, zonGwh: zo ? zo.som / 1000 : null });
    }
    // prijsrichting per dag: hernieuwbaar (wind gem + zon/24) en temperatuur t.o.v. vandaag
    const ren = x => (x.windGw || 0) + (x.zonGwh || 0) / 24;
    const renV = (A.windM ? A.windM.gem / 1000 : 0) + (A.zonM ? A.zonM.som / 1000 / 24 : 0); // referentie = doeldag
    const tV = A.weerM ? (A.weerM.tmin + A.weerM.tmax) / 2 : 10;
    for (const x of A.week) {
      const r = ren(x); const t = x.tmin != null ? (x.tmin + x.tmax) / 2 : tV;
      const score = (r - renV) * 1.0 + (t - tV) * 0.08; // + = goedkoper
      x.richting = score > 0.6 ? 'goedkoper' : score < -0.6 ? 'duurder' : 'gelijk'; x.score = Math.round(score * 100) / 100;
      // v1.0.15: reden per dag uit de eigen cijfers van die dag (geen vaste formule meer)
      const windV = A.windM ? A.windM.gem / 1000 : null, zonV = A.zonM ? A.zonM.som / 1000 : null;
      x.redenen = [];
      if (x.windGw != null && (x.windGw < 1 || (windV != null && x.windGw < 0.7 * windV))) x.redenen.push('weinig wind');
      if (x.zonGwh != null && zonV != null && x.zonGwh < 0.7 * zonV) x.redenen.push('weinig zon');
      if (x.tmax != null && x.tmax <= 0) x.redenen.push('vrieskou');
      else if (x.tmin != null && x.tmin <= -3) x.redenen.push('nachtvorst');
      else if (x.tmin != null && t < tV - 3) x.redenen.push('kouder weer');
    }
    A.richtingMorgen = A.week[0] ? A.week[0].richting : 'gelijk';
    // mix: laatste 24 u beschikbaar
    if (d.mix && d.mix.uren && d.mix.uren.length) {
      const n = d.mix.uren.length, i0 = Math.max(0, n - 48);
      const g = t => { const a = (d.mix.mix[t] || []).slice(i0).filter(x => x != null); return a.length ? a.reduce((x, y) => x + y, 0) / a.length : 0; };
      A.mix = { nucleair: g('Nuclear'), gas: g('Natural Gas'), wind: g('Wind Onshore') + g('Wind Offshore'), zon: g('Solar'), water: g('Water'), opslag: g('Energy Storage'), overig: g('Biofuels') + g('Other') + g('Other Fossil Fuels') };
      A.mix.tot = Object.values(A.mix).reduce((a, b) => a + b, 0);
      const gk = Object.keys(d.mix.grens || {});
      const imp = []; for (let i = i0; i < n; i++) { let s = 0, ok = false; for (const k of gk) { const v = d.mix.grens[k][i]; if (v != null) { s += v; ok = true; } } if (ok) imp.push(-s); }
      A.netImport = imp.length ? imp.reduce((a, b) => a + b, 0) / imp.length : null;
      A.grens = {}; for (const k of gk) { const a = d.mix.grens[k].slice(i0).filter(x => x != null); if (a.length) A.grens[k] = a.reduce((x, y) => x + y, 0) / a.length; }
      A.mixTot = d.mix.laatste;
    }
    A.gas = d.gas || null;
    A.gasHist = d.gasHist || null; A.gasBasis = A.gasHist && A.gasHist.length ? A.gasHist[0].v : null;
    // v1.0.4: «verhaal van de dag» → keuze van het thematische sfeerbeeld (Unsplash, enkel met sleutel)
    A.verhaal = (() => {
      const m = A.mix, tot = m && m.tot || 0, g = A.gas || {}, t = g.ttf, o = g.opslag && g.opslag.eu;
      if (A.negatief.length) return 'zon';
      if (m && tot && (m.nucleair < 1500 || m.nucleair / tot < 0.2)) return 'kern';
      if ((A.windM && A.windM.gem >= 3500) || (A.weerM && A.weerM.windmax >= 55)) return 'wind';
      const ttfSprong = t && t.vorige_slot ? Math.abs(t.prijs / t.vorige_slot - 1) >= 0.05 : false;
      const opslagLaag = o && o.vol_pct != null && o.vorig_jaar_pct != null && o.vol_pct - o.vorig_jaar_pct <= -10;
      if ((m && tot && m.gas / tot >= 0.3) || ttfSprong || opslagLaag) return 'gas';
      if (A.netImport != null && A.netImport >= 2500) return 'import';
      if (A.weerM && (A.weerM.tmin + A.weerM.tmax) / 2 <= 2) return 'koude';
      return 'weer';
    })();
    // check: gisteren voorspelden we de richting van onze doeldag t.o.v. vandaag; nu kennen we de echte prijs
    if (vorige && vorige.editie === 'avond' && vorige.doel === d.datum && vorige.richtingMorgen && A.gemM != null && A.gemV != null) {
      const werd = A.gemM < A.gemV - 5 ? 'goedkoper' : A.gemM > A.gemV + 5 ? 'duurder' : 'gelijk';
      A.check = { voorspeld: vorige.richtingMorgen, werd, juist: werd === vorige.richtingMorgen, gemVandaag: A.gemV, gemDoel: A.gemM };
    }
    return A;
  }

  // ── script (vast format) ───────────────────────────────────────────────────────────────────
  const GRENS = { France: 'Frankrijk', Netherlands: 'Nederland', Germany: 'Duitsland', UnitedKingdom: 'het VK', Luxembourg: 'Luxemburg' };
  // v1.1.0: avondgroeten met «energiedag»; d = dagnaam van de doeldag
  const GROET = [d => `Fijne avond, en ${d} een goede energiedag!`, d => `Een slimme energiedag ${d} gewenst!`, () => 'Tot morgenavond, en een goede energiedag!', d => `Fijne avond. Maak er ${d} een slimme energiedag van!`, () => 'Laad goed op vannacht, en een goede energiedag!', d => `Slaap wel, en een goede energiedag ${d}!`];
  const GROET_WEEKEND = [() => 'Fijn weekend, en goede energiedagen! Tot zondagavond.', () => 'Een rustig weekend en slimme energiedagen gewenst!', () => 'Tot zondagavond, en een fijn energieweekend!'];
  function afsluiter(datum, doel) {
    const d = new Date(datum + 'T12:00:00Z'), dag = Math.floor(d / 864e5), wk = Math.floor((dag + 4) / 7); // weken met zondag-start
    if (d.getUTCDay() === 5) return GROET_WEEKEND[wk % GROET_WEEKEND.length]();
    const wd = Math.min(4, d.getUTCDay()); // zo=0 … do=4
    return GROET[(wk * 5 + wd) % GROET.length](dagNaam(doel)); // uitzendteller → geen vaste groet per weekdag
  }
  const hoofd = t => t.charAt(0).toUpperCase() + t.slice(1);
  function maakScript(A) {
    // v1.1.0: AVONDEDITIE (18u50) — gaat over vanavond + de volledige volgende dag (prijzen dan al gekend), daarna de week
    const sc = [], DOEL = dagNaam(A.doel);
    sc.push({ id: 'intro', zinnen: [`Goedenavond. Dit is het energieweerbericht voor ${datumLang(A.doel)}.`] });
    // 1. weer van de doeldag in energietermen
    const z = [], w = A.weerM;
    if (w) z.push(`${hoofd(DOEL)} ${nl0(w.tmin)} tot ${nl0(w.tmax)} graden${w.regen >= 1 ? `, ${nl0(w.regen)} millimeter regen` : ''}${w.zonuren >= 1 ? ` en ${nl0(w.zonuren)} uur zon` : ''}.`);
    if (w && (w.tmin + w.tmax) / 2 < 3) z.push(`Het wordt koud: reken op meer verbruik voor verwarming.`);
    sc.push({ id: 'weer', titel: 'Weer in energietermen', zinnen: z.length ? z : ['Het weerbericht is vandaag niet beschikbaar.'] });
    // 2. prijzen van de doeldag (day-ahead, rond 13u gepubliceerd)
    const p = [];
    if (A.gemM != null) {
      p.push(`${hoofd(DOEL)} kost stroom gemiddeld ${nl0(A.gemM)} euro per megawattuur${A.gemV != null ? (Math.abs(A.gemM - A.gemV) < 5 ? ', zoals vandaag' : `, ${A.gemM < A.gemV ? 'minder' : 'meer'} dan vandaag`) : ''}.`);
      if (A.duur) p.push(`Het duurst ${tb(A.duur)}, rond ${nl0(A.duur.g)} euro.`);
      if (A.negatief.length) p.push(`Let op: ${A.negatief.length} ${A.negatief.length === 1 ? 'uur' : 'uren'} met een negatieve prijs, vanaf ${dagPre(A.negatief[0])}${uu(A.negatief[0])}.`);
    } else p.push(`De prijzen voor ${DOEL} zijn nog niet gepubliceerd.`);
    sc.push({ id: 'prijs', titel: `Stroomprijs ${DOEL}`, zinnen: p });
    // 3. net en systeem (terugblik voorbije etmaal + gas)
    const n = [];
    if (A.mix && A.mix.tot) {
      n.push(`De voorbije 24 uur: ${nl0(A.mix.nucleair / A.mix.tot * 100)} procent kernenergie, ${nl0(A.mix.gas / A.mix.tot * 100)} procent gas en ${nl0((A.mix.wind + A.mix.zon) / A.mix.tot * 100)} procent wind en zon.`);
      if (A.netImport != null) {
        const grootste = Object.entries(A.grens || {}).sort((a, b) => a[1] - b[1])[0];
        if (Math.abs(A.netImport) >= 1500) n.push(A.netImport > 0 ? `België importeerde netto ${nl1(A.netImport / 1000)} gigawatt${grootste && grootste[1] < -100 ? `, vooral uit ${GRENS[grootste[0]] || grootste[0]}` : ''}.` : `België exporteerde netto ${nl1(-A.netImport / 1000)} gigawatt.`);
      }
    }
    if (A.gas && A.gas.ttf) {
      const o = A.gas.opslag && A.gas.opslag.eu;
      const f = A.gasBasis ? A.gas.ttf.prijs / A.gasBasis : null;
      const vgl = f == null ? '' : f >= 1.3 ? `, ${nl1(f)} keer zoveel als begin 2024` : f <= 0.77 ? `, ${nl0((1 - f) * 100)} procent goedkoper dan begin 2024` : ', ongeveer zoals begin 2024';
      n.push(`Gas kost ${nl0(A.gas.ttf.prijs)} euro per megawattuur${vgl}.`);
      if (o && o.vol_pct != null && (o.vol_pct < 50 || (o.vorig_jaar_pct != null && Math.abs(o.vol_pct - o.vorig_jaar_pct) >= 15))) n.push(`De Europese gasopslag is voor ${nl0(o.vol_pct)} procent vol${o.vorig_jaar_pct != null ? `, vorig jaar ${nl0(o.vorig_jaar_pct)}` : ''}.`);
    }
    if (A.check && !A.check.juist && A.check.voorspeld !== 'gelijk' && A.check.werd !== 'gelijk') n.push(`Eerlijk is eerlijk: gisteren verwachtten we voor ${DOEL} ${({ goedkoper: 'goedkopere', duurder: 'duurdere' })[A.check.voorspeld]} stroom; het wordt ${A.check.werd}.`);
    sc.push({ id: 'net', titel: 'Net en markt', zinnen: n.length ? n : ['De netgegevens van Elia zijn vandaag niet beschikbaar.'] });
    // 4. actie — v1.0.10: besparing als % op de energiekost per km (4 goedkoopste vs 4 duurste komende uren)
    const a = [];
    { const kom = A.reeks.slice(A.start).filter(x => x != null).sort((x, y) => x - y);
      if (kom.length >= 8) { const lo = gem(kom.slice(0, 4)), hi = gem(kom.slice(-4)); if (hi > 0 && hi - lo > 5) A.besparing = { lo, hi, pct: Math.min(100, (hi - lo) / hi * 100) }; } }
    const bsp = A.besparing ? (A.besparing.pct >= 100 ? `Zo betaal je zelfs niets voor de energie.` : `Zo bespaar je tot ${nl0(A.besparing.pct)} procent op de energiekost per kilometer.`) : null;
    if (A.negatief.length) { a.push(`Wat raden we aan? Verschuif verbruik en het laden van je vloot naar ${dagPre(A.negatief[0])}${uu(A.negatief[0])} tot ${uu(A.negatief[A.negatief.length - 1] + 1)}, en zet zonnepanelen zonder vaste vergoeding af bij een negatieve prijs.`); if (bsp) a.push(bsp); }
    else if (A.goedkoop && A.duur) {
      a.push(A.nacht ? `Wat raden we aan? Laad je vloot ${tb(A.nacht)}, of overdag ${tbZonder(A.goedkoop, A.nacht)}.` : `Wat raden we aan? Laad je elektrische vloot bij voorkeur ${tb(A.goedkoop)}.`);
      if (bsp) a.push(bsp);
      a.push(`Batterij vol vóór ${voor(A.duur.van)}.`);
    } else a.push('Wat raden we aan? Er zijn geen uitgesproken goedkope of dure uren; houd je normale planning aan.');
    sc.push({ id: 'actie', titel: 'Actie', zinnen: a });
    // 5. de dagen daarna — enkel waarschuwen voor duurdere dagen, met de reden uit de cijfers van díe dag
    const wk = [];
    const alleDuur = A.week.filter(x => x.richting === 'duurder');
    if (alleDuur.length) {
      // enkel de één of twee duurste dagen noemen (in kalendervolgorde), reden uit hun eigen cijfers
      const top = alleDuur.slice().sort((x, y) => x.score - y.score).slice(0, 2).sort((x, y) => x.datum < y.datum ? -1 : 1);
      const namen = top.map(x => dagNaam(x.datum)), red = [...new Set(top.flatMap(x => x.redenen || []))];
      const lijst = red.length > 1 ? red.slice(0, -1).join(', ') + ' en ' + red[red.length - 1] : red[0];
      const wie = namen.join(' en ');
      wk.push(alleDuur.length > 2 ? `Daarna wordt stroom duurder, vooral ${wie}${lijst ? ': ' + lijst : ''}.` : `Daarna: opgelet voor ${wie}${lijst ? ': ' + lijst + ', dus duurdere stroom' : ', dan verwachten we duurdere stroom'}.`);
    } else if (A.week.some(x => x.richting === 'goedkoper')) wk.push(`Daarna verwachten we geen duurdere dagen; ${dagNaam(A.week.find(x => x.richting === 'goedkoper').datum)} wordt wellicht goedkoper.`);
    else wk.push('Daarna verwachten we geen grote uitschieters.');
    sc.push({ id: 'week', titel: 'De dagen daarna', zinnen: wk });
    // 6. CTA — kort + wisselende groet met «energiedag»
    sc.push({ id: 'cta', geenCaption: true, naloop: 5, zinnen: ['Vraag een analyse op maat. ' + afsluiter(A.datum, A.doel)] });
    return sc;
  }

  // ── TTS ────────────────────────────────────────────────────────────────────────────────────
  // v1.0.2: stem roteert per aflevering (vaste stem binnen één video). Lijst via OPENAI_TTS_VOICES (komma's);
  //   OPENAI_TTS_VOICE = één vaste stem (wint). Index = dagnummer sinds 1970, dus elke werkdag een andere.
  // v1.0.6: drie stemmen per aflevering — presentator (intro t.e.m. net), adviseur (actie + vooruitzicht) en
  //   afsluiter (CTA). Rotatie per dag over OPENAI_TTS_VOICES; OPENAI_TTS_VOICE zet de presentator vast.
  let _stemmen = null;
  let _asrTaal = 'nl';   // v1.14.0: taal van de stemcontrole (uitlegvideo FR/EN)
  function stemmenVoor(datum) {
    const l = (process.env.OPENAI_TTS_VOICES || 'marin,cedar,coral,sage,verse').split(',').map(x => x.trim()).filter(Boolean);
    const n = Math.floor(Date.parse(datum + 'T12:00:00Z') / 864e5);
    const hoofd = process.env.OPENAI_TTS_VOICE || l[n % l.length];
    const rest = l.filter(x => x !== hoofd); if (!rest.length) rest.push(hoofd);
    return { hoofd, advies: rest[n % rest.length], cta: rest[(n + 1) % rest.length] };
  }
  const ROL = { actie: 'advies', week: 'advies', cta: 'cta' };
  const ROL_INSTR = {
    hoofd: 'Je bent een Vlaamse weerpresentator op de radio. Spreek natuurlijk, warm en betrokken, met levendige intonatie en een glimlach in de stem. Vlot tempo, korte natuurlijke pauzes. Nederlands met een Vlaamse tongval. Getallen voluit.',
    advies: 'Je bent een Vlaamse energie-adviseur die een bedrijfsleider concreet coacht. Praktisch, zelfzeker en vriendelijk, met nadruk op de uren en wat te doen. Vlot tempo, natuurlijke intonatie. Nederlands met een Vlaamse tongval. Getallen voluit.',
    cta: 'Je bent een rustige, uitnodigende Vlaamse stem die een persoonlijk aanbod doet. Warm, kort en duidelijk, zonder verkooppraat. Nederlands met een Vlaamse tongval.'
  };
  async function tts(tekst, uitPad, rol = 'hoofd') {
    const stem = (_stemmen && _stemmen[rol]) || 'marin';
    const prov = (process.env.TTS_PROVIDER || '').toLowerCase();
    if (prov === 'openai' && process.env.OPENAI_API_KEY) {
      const r = await fetch('https://api.openai.com/v1/audio/speech', { method: 'POST', headers: { Authorization: `Bearer ${process.env.OPENAI_API_KEY}`, 'content-type': 'application/json' },
        body: JSON.stringify({ model: 'gpt-4o-mini-tts', voice: stem, input: tekst, response_format: 'mp3', instructions: ROL_INSTR[rol] || ROL_INSTR.hoofd }) });
      if (!r.ok) throw new Error('openai tts ' + r.status + ' ' + (await r.text()).slice(0, 200));
      fs.writeFileSync(uitPad, Buffer.from(await r.arrayBuffer())); return true;
    }
    if (prov === 'elevenlabs' && process.env.ELEVENLABS_API_KEY && process.env.ELEVENLABS_VOICE_ID) {
      const r = await fetch(`https://api.elevenlabs.io/v1/text-to-speech/${process.env.ELEVENLABS_VOICE_ID}?output_format=mp3_44100_128`, { method: 'POST', headers: { 'xi-api-key': process.env.ELEVENLABS_API_KEY, 'content-type': 'application/json' },
        body: JSON.stringify({ text: tekst, model_id: 'eleven_multilingual_v2', language_code: 'nl', voice_settings: { stability: 0.5, similarity_boost: 0.75 } }) });
      if (!r.ok) throw new Error('elevenlabs tts ' + r.status);
      fs.writeFileSync(uitPad, Buffer.from(await r.arrayBuffer())); return true;
    }
    return false;
  }
  const run = (cmd, args) => new Promise((ok, ko) => execFile(cmd, args, { maxBuffer: 64 * 1024 * 1024 }, (e, so, se) => e ? ko(new Error(cmd + ': ' + (se || e.message).slice(-600))) : ok(so)));
  async function duur(p) { const o = await run('ffprobe', ['-v', 'error', '-show_entries', 'format=duration', '-of', 'csv=p=0', p]); return parseFloat(o) || 0; }

  // ── beelden (SVG/HTML) ─────────────────────────────────────────────────────────────────────
  const C = { bg: '#14203a', kaart: '#1c2b4d', tekst: '#ffffff', grijs: '#b9c4d6', groen: '#05B050', blauw: '#4ea1ff', oranje: '#f0a500', rood: '#f85149', paars: '#a371f7', windG: '#39d353', water: '#388bfd', cyan: '#56d4dd', spot: '#ffd33d' };
  function prijsSvg(A, w, h) {
    const reeks = A.pVandaag.concat(A.morgenBekend ? A.pMorgen : []);
    const vals = reeks.filter(x => x != null); if (!vals.length) return '';
    const lo = Math.min(0, ...vals), hi = Math.max(...vals) * 1.08, n = reeks.length, bw = w / n;
    const y = v => h - 70 - (v - lo) / (hi - lo) * (h - 90); // onderaan ruimte voor uren + dag
    let s = `<svg width="${w}" height="${h}" style="overflow:visible" xmlns="http://www.w3.org/2000/svg">`;
    if (lo < 0) s += `<line x1="0" x2="${w}" y1="${y(0)}" y2="${y(0)}" stroke="${C.grijs}" stroke-width="2"/>`;
    reeks.forEach((v, i) => {
      if (v == null) return;
      const h0 = i % 24;
      const kl = i < (A.start || 0) ? '#2a3550' : inB(A.nacht, i) ? '#2f8f5b' : inB(A.goedkoop, i) ? C.groen : inB(A.duur, i) ? C.rood : v < 0 ? C.groen : (i >= 24 ? '#3d6db0' : C.blauw);
      const y1 = y(Math.max(v, 0)), y2 = y(Math.min(v, 0));
      s += `<rect x="${i * bw + 2}" y="${Math.min(y1, y2)}" width="${bw - 4}" height="${Math.max(2, Math.abs(y2 - y1))}" rx="3" fill="${kl}"/>`;
    });
    // v1.0.2: uren om de 3 u onder de staven, daaronder de dag per blok van 24 u
    const dagen = [A.datum].concat(A.morgenBekend ? [plusDag(A.datum, 1)] : []);
    dagen.forEach((dg, di) => {
      const x0 = di * 24 * bw;
      for (let t = 0; t < 24; t += 3) s += `<text x="${(x0 + (t + 0.5) * bw).toFixed(1)}" y="${h - 40}" fill="${C.grijs}" font-size="${dagen.length > 1 ? 21 : 26}" text-anchor="middle">${t}u</text>`;
      const lbl = new Date(dg + 'T12:00:00Z'); const naam = `${WD[lbl.getUTCDay()]} ${lbl.getUTCDate()}/${lbl.getUTCMonth() + 1}`;
      s += `<line x1="${(x0 + 4).toFixed(1)}" x2="${(x0 + 24 * bw - 4).toFixed(1)}" y1="${h - 30}" y2="${h - 30}" stroke="#2c3e63" stroke-width="2"/>`;
      s += `<text x="${(x0 + 12 * bw).toFixed(1)}" y="${h - 4}" fill="#e8edf5" font-size="28" font-weight="600" text-anchor="middle">${di === 0 ? 'vandaag · ' : 'morgen · '}${naam}</text>`;
      if (di > 0) s += `<line x1="${x0.toFixed(1)}" x2="${x0.toFixed(1)}" y1="20" y2="${h - 30}" stroke="#2c3e63" stroke-width="2" stroke-dasharray="6 6"/>`;
    });
    s += `<text x="${w - 4}" y="${y(hi / 1.08) - 6}" fill="${C.grijs}" font-size="24" text-anchor="end">${nl0(Math.max(...vals))} €/MWh</text>`;
    return s + '</svg>';
  }
  function gasSvg(A, w, h) {
    const hst = (A.gasHist || []).slice(); if (hst.length < 3) return '';
    const nu = A.gas && A.gas.ttf && A.gas.ttf.prijs; const pts = hst.map(x => x.v).concat(nu ? [nu] : []);
    const hi = Math.max(...pts) * 1.12, lo = 0, N = pts.length;
    const x = i => 10 + i / (N - 1) * (w - 120), y = v => h - 34 - (v - lo) / (hi - lo) * (h - 50);
    let p = `M${x(0)},${y(pts[0])}`; pts.forEach((v, i) => { if (i) p += `L${x(i).toFixed(1)},${y(v).toFixed(1)}`; });
    let s = `<svg width="${w}" height="${h}" style="overflow:visible" xmlns="http://www.w3.org/2000/svg">`;
    s += `<path d="${p}L${x(N - 1)},${y(0)}L${x(0)},${y(0)}Z" fill="${C.rood}" opacity=".18"/><path d="${p}" stroke="${C.rood}" stroke-width="4" fill="none" stroke-linejoin="round"/>`;
    s += `<circle cx="${x(0)}" cy="${y(pts[0])}" r="6" fill="${C.rood}"/><text x="${x(0) + 10}" y="${y(pts[0]) - 12}" fill="${C.grijs}" font-size="24">${nl0(pts[0])}</text>`;
    if (nu) s += `<circle cx="${x(N - 1)}" cy="${y(nu)}" r="10" fill="#fff" stroke="${C.rood}" stroke-width="5"/><text x="${x(N - 1) + 18}" y="${y(nu) + 9}" fill="#fff" font-size="30" font-weight="800">${nl0(nu)}</text>`;
    hst.forEach((q, i) => { if (q.m.endsWith('-01')) s += `<text x="${x(i)}" y="${h - 4}" fill="${C.grijs}" font-size="22">${q.m.slice(0, 4)}</text><line x1="${x(i)}" x2="${x(i)}" y1="${y(0)}" y2="${y(0) + 8}" stroke="${C.grijs}"/>`; });
    if (nu) s += `<text x="${x(N - 1)}" y="${h - 4}" fill="#e8edf5" font-size="22" text-anchor="middle">nu</text>`;
    return s + '</svg>';
  }
  const MIXGROEPEN = [['kern', ['Nuclear'], C.paars], ['gas', ['Natural Gas'], C.rood], ['wind', ['Wind Offshore', 'Wind Onshore'], C.windG], ['zon', ['Solar'], C.oranje], ['water', ['Water'], C.water], ['opslag', ['Energy Storage'], C.cyan], ['biomassa', ['Biofuels'], '#a0784a'], ['overig', ['Other', 'Other Fossil Fuels'], '#6e7681']];
  function mixSvg(d, w, h) {
    if (!d.mix || !d.mix.uren) return '';
    const n = d.mix.uren.length, i0 = Math.max(0, n - 48), N = n - i0;
    const T = MIXGROEPEN.map(([nm, keys, kl]) => { const a = []; for (let i = i0; i < n; i++) { let v = 0; for (const k of keys) v += (d.mix.mix[k] || [])[i] || 0; a.push(v); } return [nm, kl, a]; }).filter(([, , a]) => a.some(v => v > 5));
    mixSvg.leg = T.map(([nm, kl]) => [nm, kl]);
    const tot = []; for (let i = 0; i < N; i++) { let s = 0; for (const [, , a] of T) s += a[i]; tot.push(s); }
    const imp = []; const gk = Object.keys(d.mix.grens || {}); for (let i = 0; i < N; i++) { let s = 0, ok = false; for (const k of gk) { const v = d.mix.grens[k][i0 + i]; if (v != null) { s += v; ok = true; } } imp.push(ok ? -s : null); }
    const hi = Math.max(...tot, ...imp.filter(x => x != null)) * 1.05 || 1, x = i => i / (N - 1) * w, y = v => h - 34 - v / hi * (h - 44);
    let s = `<svg width="${w}" height="${h}" xmlns="http://www.w3.org/2000/svg">`, onder = new Array(N).fill(0);
    for (const [, kl, a] of T) {
      const boven = onder.map((o, i) => o + (a[i] || 0));
      let p = `M${x(0)},${y(onder[0])}`; for (let i = 0; i < N; i++) p += `L${x(i)},${y(boven[i])}`; for (let i = N - 1; i >= 0; i--) p += `L${x(i)},${y(onder[i])}`;
      s += `<path d="${p}Z" fill="${kl}" opacity="0.92"/>`; onder = boven;
    }
    let pl = ''; imp.forEach((v, i) => { if (v != null) pl += (pl ? 'L' : 'M') + x(i) + ',' + y(Math.max(0, v)); });
    s += `<path d="${pl}" stroke="#ffffff" stroke-width="4" stroke-dasharray="10 8" fill="none"/>`;
    // v1.1.1: day-ahead spotprijs als gele lijn op een eigen schaal (rechts, €/MWh)
    const sp = []; for (let i = 0; i < N; i++) { const l = lokaalUur(d.mix.uren[i0 + i]); const v = d.prijs && d.prijs[l.datum + 'T' + String(l.uur).padStart(2, '0')]; sp.push(v == null ? null : v); }
    const spv = sp.filter(v => v != null);
    if (spv.length > 4) {
      const pHi = Math.max(...spv) * 1.08, pLo = Math.min(0, ...spv), yp = v => h - 34 - (v - pLo) / (pHi - pLo || 1) * (h - 44);
      let pp = ''; sp.forEach((v, i) => { if (v != null) pp += (pp && sp[i - 1] != null ? 'L' : 'M') + x(i).toFixed(1) + ',' + yp(v).toFixed(1); });
      s += `<path d="${pp}" stroke="#000" stroke-opacity=".35" stroke-width="9" fill="none" stroke-linejoin="round"/><path d="${pp}" stroke="${C.spot}" stroke-width="5" fill="none" stroke-linejoin="round"/>`;
      let li = sp.length - 1; while (li > 0 && sp[li] == null) li--;
      s += `<circle cx="${x(li)}" cy="${yp(sp[li])}" r="8" fill="${C.spot}"/><text x="${Math.min(w - 4, x(li) - 12)}" y="${yp(sp[li]) - 16}" fill="${C.spot}" font-size="26" font-weight="800" text-anchor="end">${nl0(sp[li])} €/MWh</text>`;
      mixSvg.spot = true;
    } else mixSvg.spot = false;
    s += `<text x="0" y="${h - 4}" fill="${C.grijs}" font-size="22">−48 u</text><text x="${w}" y="${h - 4}" fill="${C.grijs}" font-size="22" text-anchor="end">laatste Elia-gegevens</text>`;
    s += `<text x="${w}" y="22" fill="${C.grijs}" font-size="22" text-anchor="end">${nl0(hi / 1000)} GW · stippellijn = netto import${mixSvg.spot ? ' · geel = spotprijs' : ''}</text>`;
    return s + '</svg>';
  }
  const ICOON = { goedkoper: '▼', duurder: '▲', gelijk: '■' };
  const KLEUR = { goedkoper: C.groen, duurder: C.rood, gelijk: C.grijs };
  function scenePaneel(id, A, d) {
    if (id === 'intro') return `<div class="groot">Wat doet de stroom ${esc(dagNaam(A.doel))}?</div><div class="sub2">Zondag tot vrijdag om 18u50.<br>Stroomprijs, weer en markt voor de dag die komt.<br>En wat je er mee doet.</div>`;
    if (id === 'weer') {
      const w = A.weerM || {}; const kv = [[`Temperatuur ${dagNaam(A.doel)}`, w.tmin != null ? `${nl0(w.tmin)}–${nl0(w.tmax)} °C` : '—'], ['Zon (PV België)', A.zonM ? `${nl0(A.zonM.som / 1000)} GWh` : '—'], ['Wind gemiddeld', A.windM ? `${nl1(A.windM.gem / 1000)} GW` : '—'], ['Neerslag', w.regen != null ? `${nl0(w.regen)} mm` : '—']];
      return `<div class="grid">${kv.map(([k, v]) => `<div class="tegel"><div class="tl">${k}</div><div class="tv">${v}</div></div>`).join('')}</div>`;
    }
    if (id === 'prijs') return `<div class="kpi"><span>${esc(dagNaam(A.doel))} gemiddeld <b>${A.gemM != null ? nl0(A.gemM) : '—'} €/MWh</b></span><span style="color:${C.groen}">goedkoop ${A.nacht ? kort(A.nacht) + ' · ' : ''}${A.goedkoop ? kort(A.goedkoop) : '—'}</span><span style="color:${C.rood}">duur ${A.duur ? kort(A.duur) : '—'}</span></div>${prijsSvg(A, 960, 480)}`;
    if (id === 'net') {
      const g = A.gas && A.gas.ttf, o = A.gas && A.gas.opslag && A.gas.opslag.eu;
      return `${mixSvg(d, 960, 300)}<div class="leg">${(mixSvg.leg || []).concat(mixSvg.spot ? [['spotprijs', C.spot]] : []).map(([k, c]) => `<span><i style="background:${c}"></i>${k}</span>`).join('')}</div>${A.gasHist && A.gasHist.length > 2 ? `<div class="sub2" style="font-size:26px;margin-top:6px">Europese gasprijs sinds 1/1/2024 (€/MWh, maandgemiddelde · nu = TTF)</div>${gasSvg(A, 960, 175)}` : ''}<div class="kpi">${g ? `<span>TTF gas <b>${nl0(g.prijs)} €/MWh</b></span>` : ''}${o && o.vol_pct != null ? `<span>EU-gasopslag <b>${nl0(o.vol_pct)}%</b>${o.vorig_jaar_pct != null ? ` (vorig jaar ${nl0(o.vorig_jaar_pct)}%)` : ''}</span>` : ''}</div>`;
    }
    if (id === 'actie') return `${!A.negatief.length && A.nacht ? `<div class="actie" style="font-size:76px;white-space:nowrap">🌙 ${kort(A.nacht)}</div>` : ''}<div class="actie" style="font-size:76px;white-space:nowrap">${A.negatief.length ? `⚡ ${A.negatief[0] >= 24 ? DOELNAAM.slice(0, 2) + ' ' : ''}${uu(A.negatief[0])}–${uu(A.negatief[A.negatief.length - 1] + 1)}` : A.goedkoop ? `🔌 ${kort(A.goedkoop)}` : '—'}</div><div class="sub2">${A.duur && !A.negatief.length ? `🔋 vol vóór ${voor(A.duur.van)}` : ''}</div>${A.besparing ? `<div class=\"sub\" style=\"color:#4be08a\">💶 tot ${nl0(A.besparing.pct)} % lagere energiekost per km</div><div class=\"sub2\" style=\"font-size:24px\">4 goedkoopste t.o.v. 4 duurste komende uren (${nl0(A.besparing.lo)} vs ${nl0(A.besparing.hi)} €/MWh) · enkel energieprijs</div>` : ''}`;
    if (id === 'week') return `<div class="week">${A.week.map(x => `<div class="wd"><div class="wn">${x.dag}</div><div class="wt">${x.tmin != null ? nl0(x.tmin) + '/' + nl0(x.tmax) + '°' : '—'}</div><div class="wv">💨 ${x.windGw != null ? nl1(x.windGw) : '—'}</div><div class="wv">☀️ ${x.zonGwh != null ? nl0(x.zonGwh) : '—'}</div><div class="wr" style="color:${KLEUR[x.richting]}">${ICOON[x.richting]}</div></div>`).join('')}</div><div class="sub2">💨 wind GW · ☀️ zon GWh · ▼ goedkoper ▲ duurder dan vandaag (verwachting)</div>`;
    if (id === 'cta') return `<div class="ctarij">${A.qr ? `<div class="qrk"><img src="${A.qr}"></div>` : ''}<div><div class="sub2" style="font-size:40px;color:#e8edf5;line-height:1.2">Wat betekent dit voor jouw bedrijf?</div>${A.qr ? `<div class="sub2" style="margin-top:18px">Scan de code: je mail staat klaar,<br>voeg enkel je factuur toe.</div>` : ''}</div></div><div class="cta">Je afrekening naar</div><div class="cta" style="color:#4be08a;font-size:54px;white-space:nowrap">${CTA_MAIL}</div><div class="sub2">Analyse op maat terug.</div>`;
    return '';
  }
  // ── weerbeeld van de dag (v1.0.2) ─────────────────────────────────────────────────────────
  // Zonder sleutel: getekend sfeerbeeld (lucht volgens het weer van vandaag, Vlaams landschap met windmolens).
  // Met UNSPLASH_ACCESS_KEY: echte foto volgens het weertype (gratis licentie, vermelding fotograaf in beeld).
  function weerType(code) {
    if (code == null) return 'bewolkt';
    if (code >= 95) return 'onweer'; if (code >= 71 && code <= 77 || code === 85 || code === 86) return 'sneeuw';
    if (code >= 51 && code <= 67 || code >= 80 && code <= 82) return 'regen'; if (code === 45 || code === 48) return 'mist';
    if (code === 3) return 'bewolkt'; if (code === 2) return 'halfbewolkt'; return 'helder';
  }
  function luchtSvg(type) {
    const L = { helder: ['#3f8fd8', '#bfe0f6'], halfbewolkt: ['#5b98cf', '#d3e4f0'], bewolkt: ['#7d8a9b', '#c8cfd8'], regen: ['#4e5b6c', '#9aa6b4'], mist: ['#aab4bd', '#e2e6e9'], sneeuw: ['#93a7bd', '#e6edf3'], onweer: ['#2c3442', '#6b7584'] }[type] || ['#7d8a9b', '#c8cfd8'];
    const wolk = (x, y, s, c) => `<g fill="${c}" opacity=".92"><ellipse cx="${x}" cy="${y}" rx="${110 * s}" ry="${42 * s}"/><ellipse cx="${x - 60 * s}" cy="${y + 8 * s}" rx="${70 * s}" ry="${34 * s}"/><ellipse cx="${x + 55 * s}" cy="${y - 18 * s}" rx="${75 * s}" ry="${45 * s}"/></g>`;
    let g = `<defs><linearGradient id="l" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="${L[0]}"/><stop offset="1" stop-color="${L[1]}"/></linearGradient><radialGradient id="z"><stop offset="0" stop-color="#fff7d6"/><stop offset=".35" stop-color="#ffe08a" stop-opacity=".9"/><stop offset="1" stop-color="#ffe08a" stop-opacity="0"/></radialGradient></defs><rect width="1080" height="760" fill="url(#l)"/>`;
    if (type === 'helder' || type === 'halfbewolkt') g += `<circle cx="820" cy="170" r="230" fill="url(#z)"/><circle cx="820" cy="170" r="62" fill="#fff6c9"/>`;
    if (type === 'halfbewolkt') g += wolk(300, 190, 1.2, '#ffffff') + wolk(640, 120, 0.8, '#f4f7fa');
    if (['bewolkt', 'regen', 'onweer', 'sneeuw'].includes(type)) { const c = type === 'bewolkt' ? '#e3e7ec' : type === 'sneeuw' ? '#f2f5f8' : '#8b95a3'; g += wolk(220, 150, 1.5, c) + wolk(620, 110, 1.7, c) + wolk(960, 190, 1.3, c) + wolk(420, 260, 1.2, c); }
    if (type === 'regen' || type === 'onweer') { let r = ''; for (let k = 0; k < 140; k++) { const x = (k * 97) % 1100, y = 230 + (k * 53) % 420; r += `<line x1="${x}" y1="${y}" x2="${x - 14}" y2="${y + 38}"/>`; } g += `<g stroke="#dde4ec" stroke-width="3" opacity=".55">${r}</g>`; }
    if (type === 'onweer') g += `<path d="M640 200 L600 320 L640 320 L590 450 L690 290 L648 290 L690 200Z" fill="#fff3b0"/>`;
    if (type === 'sneeuw') { let r = ''; for (let k = 0; k < 120; k++) r += `<circle cx="${(k * 89) % 1080}" cy="${200 + (k * 61) % 460}" r="${3 + k % 4}"/>`; g += `<g fill="#fff" opacity=".85">${r}</g>`; }
    if (type === 'mist') for (let k = 0; k < 5; k++) g += `<rect x="-50" y="${330 + k * 70}" width="1200" height="34" rx="17" fill="#fff" opacity=".35"/>`;
    // landschap: polders, populieren, windmolens
    const veld = type === 'sneeuw' ? ['#dfe6ec', '#c9d3dc'] : ['#5f7d4f', '#46623b'];
    g += `<path d="M0 600 Q270 560 540 590 T1080 575 V760 H0Z" fill="${veld[0]}"/><path d="M0 655 Q300 620 620 650 T1080 640 V760 H0Z" fill="${veld[1]}"/>`;
    for (const x of [80, 110, 140, 975, 1005]) g += `<ellipse cx="${x}" cy="565" rx="11" ry="46" fill="#3c5435"/>`;
    for (const [x, y, s] of [[330, 590, 1], [470, 585, 0.8], [760, 580, 1.15]]) {
      const h = 210 * s; g += `<g stroke="#f1f3f5" stroke-linecap="round"><line x1="${x}" y1="${y}" x2="${x}" y2="${y - h}" stroke-width="${7 * s}"/>`;
      for (const a of [0, 120, 240]) { const r = (a - 90) * Math.PI / 180, l = 95 * s; g += `<line x1="${x}" y1="${y - h}" x2="${(x + Math.cos(r) * l).toFixed(1)}" y2="${(y - h + Math.sin(r) * l).toFixed(1)}" stroke-width="${6 * s}"/>`; }
      g += `<circle cx="${x}" cy="${y - h}" r="${8 * s}" fill="#f1f3f5"/></g>`;
    }
    if (type === 'mist') g += `<rect width="1080" height="760" fill="#e9edf0" opacity=".35"/>`;
    return 'data:image/svg+xml;base64,' + Buffer.from(`<svg xmlns="http://www.w3.org/2000/svg" width="1080" height="760" viewBox="0 0 1080 760">${g}</svg>`).toString('base64');
  }
  const THEMA = { advies: 'electric car charging station', adviesZon: 'solar panels roof business', kern: 'nuclear power plant cooling tower', gas: 'gas pipeline industry', wind: 'offshore wind farm', zon: 'solar panels sunlight', import: 'high voltage power lines', koude: 'frost winter morning landscape' };
  // v1.4.0: Unsplash-richtlijnen — vermelding fotograaf + Unsplash met UTM-links (utm_source = naam van de app)
  const UNSPLASH_UTM = 'utm_source=energie_compas&utm_medium=referral';
  const utm = u => u ? u + (u.includes('?') ? '&' : '?') + UNSPLASH_UTM : '';
  const UNSPLASH_LINK = utm('https://unsplash.com/');
  function fotoLijst(A) {   // unieke fotografen van de foto's in deze aflevering (weerbeeld, thema, advies)
    const uit = [], gezien = {};
    for (const [rol, f] of [['weer', A.weerFoto], ['thema', A.themaFoto], ['advies', A.adviesFoto]]) {
      if (!f || !f.naam) continue; const k = f.profiel || f.naam; if (gezien[k]) continue; gezien[k] = 1;
      uit.push({ rol, naam: f.naam, profiel: f.profiel || '', foto: f.link || '', id: f.id || null });
    }
    return uit;
  }
  function fotoCreditHtml(fotos, stijl) {   // «Foto van <a>naam</a> op <a>Unsplash</a>»
    if (!fotos || !fotos.length) return '';
    const a = (u, t) => `<a href="${esc(u)}" style="${stijl || 'color:#7b8794'}">${esc(t)}</a>`;
    return (fotos.length > 1 ? 'Foto’s: ' : '') + fotos.map(f => `Foto van ${f.profiel ? a(f.profiel, f.naam) : esc(f.naam)} op ${a(UNSPLASH_LINK, 'Unsplash')}`).join(' · ');
  }
  async function weerFoto(type, datum, thema) {
    const key = process.env.UNSPLASH_ACCESS_KEY; if (!key) return null;
    const q = thema && THEMA[thema] ? THEMA[thema] : { helder: 'sunny countryside Belgium', halfbewolkt: 'clouds fields Flanders', bewolkt: 'overcast sky landscape Belgium', regen: 'rain city Belgium', mist: 'foggy morning Flanders', sneeuw: 'snow landscape Belgium', onweer: 'storm clouds landscape' }[type];
    try {
      const j = await jget(`https://api.unsplash.com/search/photos?query=${encodeURIComponent(q)}&orientation=landscape&per_page=20&content_filter=high&client_id=${encodeURIComponent(key)}`);
      const lijst = (j.results || []).filter(x => x.urls); if (!lijst.length) return null;
      const f = lijst[(Date.parse(datum) / 864e5 | 0) % lijst.length];
      fetch(`${f.links.download_location}${f.links.download_location.includes('?') ? '&' : '?'}client_id=${encodeURIComponent(key)}`).catch(() => {}); // Unsplash-richtlijn: download melden
      const naam = (f.user && f.user.name) || 'Unsplash';
      return { url: f.urls.regular, credit: `${thema ? 'Sfeerbeeld · ' : ''}Foto: ${naam} op Unsplash`, thema: thema || null,   // v1.4.0
        naam, profiel: utm(f.user && f.user.links && f.user.links.html || ''), link: utm(f.links && f.links.html || ''), id: f.id || null };
    } catch (e) { log('unsplash:', e.message); return null; }
  }

  // Look-and-feel = LinkedIn-campagne factuurcheck (navy #14203a, Poppins, groene eyebrow met streep,
  // witte koppen, groene band onderaan, witte chip met kompas-symbool + groene badge «ACTIE»).
  const FOTO = datum => { const d = new Date(datum + 'T12:00:00Z'); const n = Math.floor((d - new Date(Date.UTC(d.getUTCFullYear(), 0, 0))) / 864e5); return `https://app.energie-compas.eu/ec-img/factuurcheck/fc-${String((n % 24) + 1).padStart(2, '0')}.jpg`; };
  function sceneHtml(sc, A, d, caption, metStem) {
    const fotoScene = sc.id === 'intro' || sc.id === 'cta';
    const bg = sc.id === 'cta' ? FOTO(A.datum) : ((A.weerFoto && A.weerFoto.url) || luchtSvg(weerType((A.weerM || A.weerV) && (A.weerM || A.weerV).code)));
    const chip = `<div class="chip"><div class="kompas"><img src="https://app.energie-compas.eu/apps/ec-logo.png" onerror="this.style.display='none'"></div>${sc.id === 'actie' || sc.id === 'cta' ? '<div class="badge">ACTIE</div>' : '<div class="badge stil">18u50</div>'}</div>`;
    return `<!DOCTYPE html><html><head><meta charset="utf-8">
<link href="https://fonts.googleapis.com/css2?family=Poppins:wght@400;500;600;700;800&display=swap" rel="stylesheet">
<style>
*{box-sizing:border-box;margin:0;padding:0}body{width:${W}px;height:${H}px;background:#14203a;color:#fff;font-family:Poppins,'DejaVu Sans',Arial,sans-serif;overflow:hidden;position:relative}
.foto{position:absolute;left:0;right:0;top:0;height:760px;background:url('${bg}') center/cover}.foto.zacht{opacity:.38}
.foto:after{content:'';position:absolute;inset:0;background:linear-gradient(180deg,rgba(20,32,58,.85) 0%,rgba(20,32,58,.1) 22%,rgba(20,32,58,.55) 60%,#14203a 100%)}
.brow{position:absolute;top:56px;left:72px;right:72px;display:flex;align-items:center;gap:16px;font-size:26px;font-weight:600;letter-spacing:4px;color:#05B050;text-transform:uppercase;z-index:2}
.brow:before{content:'';width:7px;height:34px;background:#05B050;border-radius:2px}
.titel{position:absolute;top:122px;left:72px;right:72px;font-size:66px;font-weight:800;line-height:1.08;z-index:2}
.paneel{position:absolute;top:260px;left:72px;right:72px;height:660px;display:flex;flex-direction:column;justify-content:center;gap:26px;z-index:2}.paneel>*{flex-shrink:0}.paneel.net{gap:12px;top:240px;height:700px}
.paneel.onder{top:auto;bottom:420px;height:auto;justify-content:flex-end}.paneel.eind{bottom:170px}
.groot{font-size:88px;font-weight:800;line-height:1.05}.sub{font-size:40px;font-weight:600;line-height:1.3;color:#e8edf5}.sub2{font-size:31px;color:#b9c4d6;line-height:1.35}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:26px}.tegel{background:#1c2b4d;border-radius:20px;padding:34px}.tl{font-size:28px;color:#b9c4d6}.tv{font-size:60px;font-weight:800;margin-top:6px}
.kpi{display:flex;gap:30px;flex-wrap:wrap;font-size:31px;color:#b9c4d6}.kpi b{color:#fff}
.leg{display:flex;flex-wrap:wrap;gap:8px 18px;font-size:25px;color:#b9c4d6}.leg i{display:inline-block;width:20px;height:20px;border-radius:4px;margin-right:8px;vertical-align:-2px}
.actie{font-size:128px;font-weight:800;color:#05B050;line-height:1}.cta{font-size:72px;font-weight:800;line-height:1.08}
.week{display:flex;gap:14px}.wd{flex:1;background:#1c2b4d;border-radius:18px;padding:22px 6px;text-align:center}.wn{font-size:38px;font-weight:800;text-transform:capitalize}.wt{font-size:32px;font-weight:600;margin:10px 0}.wv{font-size:27px;color:#b9c4d6;margin:6px 0}.wr{font-size:46px;margin-top:10px}
.cap{position:absolute;left:56px;right:56px;bottom:150px;min-height:210px;background:rgba(8,14,28,.72);border-left:7px solid #05B050;border-radius:18px;padding:24px 34px;font-size:38px;font-weight:500;line-height:1.32;display:flex;align-items:center;z-index:3}
.voet{position:absolute;left:72px;bottom:46px;right:420px;font-size:19px;color:#7f8ca3;line-height:1.35;z-index:3}
.chip{position:absolute;right:56px;bottom:40px;background:#fff;border-radius:16px;padding:12px 16px;display:flex;align-items:center;gap:14px;z-index:3}
.kompas{width:62px;height:62px;overflow:hidden}.kompas img{height:62px;display:block}
.badge{background:#05B050;color:#fff;font-weight:800;font-size:30px;letter-spacing:3px;padding:8px 20px;border-radius:10px}.badge.stil{background:#14203a}
.band{position:absolute;left:0;right:0;bottom:0;height:12px;background:#05B050;z-index:3}
.ctarij{display:flex;gap:34px;align-items:center}.qrk{background:#fff;border-radius:18px;padding:14px;flex:0 0 auto;box-shadow:0 10px 30px rgba(0,0,0,.35)}.qrk img{width:290px;height:290px;display:block}
.foto.kort{height:600px}
</style></head><body>
${fotoScene ? `<div class="foto${sc.id === 'cta' ? ' kort' : ''}"></div>` : sc.id === 'weer' ? '<div class="foto zacht"></div>' : sc.id === 'net' && A.themaFoto ? `<div class="foto zacht" style="background-image:url('${A.themaFoto.url}')"></div>` : (sc.id === 'actie' || sc.id === 'week') && A.adviesFoto ? `<div class="foto zacht" style="background-image:url('${A.adviesFoto.url}')"></div>` : ''}
<div class="brow">Energieweerbericht · voor ${esc(datumLang(A.doel))}</div>
${sc.titel ? `<div class="titel">${esc(sc.titel)}</div>` : ''}
<div class="paneel${fotoScene ? ' onder' : ''}${sc.id === 'cta' ? ' eind' : ''}${sc.id === 'net' ? ' net' : ''}">${scenePaneel(sc.id, A, d)}</div>
${caption ? `<div class="cap">${esc(caption)}</div>` : ''}
<div class="voet">Bronnen: Elia Open Data · ENTSO-E/Energy-Charts · Open-Meteo · GIE AGSI+ · TTF: Yahoo Finance · gas historiek: IMF/FRED${sc.id === 'net' && A.themaFoto ? ' · ' + esc(A.themaFoto.credit) : (sc.id === 'actie' || sc.id === 'week') && A.adviesFoto ? ' · ' + esc(A.adviesFoto.credit) : sc.id !== 'cta' && A.weerFoto && A.weerFoto.credit ? ' · ' + esc(A.weerFoto.credit) : ''}${metStem ? ' · Stem gegenereerd met AI' : ''}</div>
${chip}<div class="band"></div>
</body></html>`;
  }

  // ── v1.0.12: openingsanimatie (kompas uit het logo) + jingle ───────────────────────────────
  //   Eigen jingle (variant A, zelf gesynthetiseerd, geen samples) in assets/. Begintune onder de animatie,
  //   daarna zachter onder de stem; eindtune onder het stilstaande eindbeeld.
  const STING_S = 2.8;
  const JINGLE_BEGIN = path.join(__dirname, 'assets', 'ewb-begin.mp3');
  const JINGLE_EINDE = path.join(__dirname, 'assets', 'ewb-einde.mp3');
  function stingHtml(A, o = {}) {
    // v1.2.2: ook bruikbaar voor liggende video's (o.bw × o.bh) en met eigen teksten (o.a, o.b)
    const bw = o.bw || W, bh = o.bh || H, k = o.bw ? (bh * 0.8) / 860 : 1, ox = o.bw ? (bw - W * k) / 2 : 0, oy = o.bw ? (bh - 860 * k) / 2 - 250 * k : 0;
    const LICHT = '#e6edf3', GROEN = '#6bae40';
    const arc = (a0, a1, r = 172, cx = 240, cy = 245) => { const p = a => [cx + r * Math.cos(a * Math.PI / 180), cy + r * Math.sin(a * Math.PI / 180)]; const [x0, y0] = p(a0), [x1, y1] = p(a1); return `M${x0.toFixed(1)},${y0.toFixed(1)} A${r},${r} 0 ${((a1 - a0 + 360) % 360) > 180 ? 1 : 0} 1 ${x1.toFixed(1)},${y1.toFixed(1)}`; };
    return `<!doctype html><html><head><meta charset="utf-8">
<link href="https://fonts.googleapis.com/css2?family=Poppins:wght@600;800&display=swap" rel="stylesheet">
<style>*{margin:0;padding:0;box-sizing:border-box}body{width:${bw}px;height:${bh}px;overflow:hidden;position:relative;font-family:Poppins,'DejaVu Sans',Arial,sans-serif;background:radial-gradient(ellipse at 50% 38%,#22345c 0%,#14203a 62%)}
#st{position:absolute;left:${ox}px;top:${oy}px;width:${W}px;height:${H}px;transform:scale(${k});transform-origin:0 0}
#sym{position:absolute;left:${(W - 500) / 2}px;top:250px;width:500px;height:480px;overflow:visible}
#wm{position:absolute;left:${(W - 738) / 2}px;top:760px;width:738px;height:204px;background:url('${process.env.EWB_ASSET_BASE || 'https://app.energie-compas.eu'}/apps/ec-logo-dark.png') -217.6px 0/955.4px 204px no-repeat;opacity:0}
#brow{position:absolute;left:0;right:0;top:1010px;text-align:center;opacity:0}
#brow .a{font-size:34px;font-weight:600;letter-spacing:7px;color:#05B050;text-transform:uppercase}
#brow .b{font-size:40px;font-weight:800;color:#fff;margin-top:12px}
.band{position:absolute;left:0;right:0;bottom:0;height:12px;background:#05B050}</style></head><body>
<div id="st"><svg id="sym" viewBox="0 0 500 480" xmlns="http://www.w3.org/2000/svg">
<defs><filter id="gl" x="-50%" y="-50%" width="200%" height="200%"><feGaussianBlur stdDeviation="9"/></filter></defs>
<path class="ring" d="${arc(154, 258)}" stroke="${LICHT}" stroke-width="15" fill="none" stroke-linecap="round" pathLength="1" stroke-dasharray="1 1" stroke-dashoffset="1"/>
<path class="ring" d="${arc(290, 70)}" stroke="${GROEN}" stroke-width="15" fill="none" stroke-linecap="round" pathLength="1" stroke-dasharray="1 1" stroke-dashoffset="1"/>
<g fill="${LICHT}"><polygon class="mk" data-o="252,30" points="252,4 228,52 276,52"/><polygon class="mk" data-o="466,242" points="492,242 446,218 446,266"/><polygon class="mk" data-o="252,452" points="252,478 228,430 276,430"/><polygon class="mk" data-o="30,242" points="4,242 50,218 50,266"/></g>
<g id="nd" opacity="0"><polygon points="0,-158 27,0 -27,0" fill="${GROEN}"/><polygon points="0,164 27,0 -27,0" fill="${LICHT}"/>
<circle id="glow" r="22" fill="${GROEN}" opacity="0" filter="url(#gl)"/><circle id="hart" r="19" fill="#14203a" stroke="${LICHT}" stroke-width="5"/></g>
</svg>
<div id="wm"></div>
<div id="brow"><div class="a">${esc(o.a || 'Energieweerbericht')}</div><div class="b">${esc(o.b || 'voor ' + datumLang(A.doel))}</div></div></div>
<div class="band"></div>
<script>
const cl=(x)=>Math.max(0,Math.min(1,x)), eo=(x)=>1-Math.pow(1-cl(x),3), bo=(x)=>{x=cl(x);const c=1.9;return 1+(c+1)*Math.pow(x-1,3)+c*Math.pow(x-1,2);};
window.setT=function(t){
  document.querySelectorAll('.ring').forEach((r,i)=>r.setAttribute('stroke-dashoffset',String(1-eo((t-0.05-i*0.08)/0.7))));
  document.querySelectorAll('.mk').forEach((m,i)=>{const s=bo((t-0.25-i*0.09)/0.3);const [ox,oy]=m.dataset.o.split(',');m.setAttribute('transform','translate('+ox+' '+oy+') scale('+Math.max(0,s)+') translate('+(-ox)+' '+(-oy)+')');});
  const tau=Math.max(0,t-0.05), hoek=37+560*Math.exp(-2.8*tau)*Math.cos(5.5*tau);
  const nd=document.getElementById('nd'); nd.setAttribute('opacity',String(cl((t-0.05)/0.2))); nd.setAttribute('transform','translate(240 248) rotate('+hoek.toFixed(2)+')');
  const p=t>=2.07?Math.exp(-(t-2.07)*5):0; document.getElementById('hart').setAttribute('r',String(19*(1+0.35*p))); document.getElementById('glow').setAttribute('opacity',String(0.9*p)); document.getElementById('glow').setAttribute('r',String(22+40*(1-p)));
  const w=eo((t-1.15)/0.5), wm=document.getElementById('wm'); wm.style.opacity=w; wm.style.transform='translateY('+(30*(1-w))+'px)';
  const b=eo((t-1.85)/0.45), br=document.getElementById('brow'); br.style.opacity=b; br.style.transform='translateY('+(24*(1-b))+'px)';
};window.setT(0);
</script></body></html>`;
  }
  async function renderSting(page, A, dir, o = {}) {
    const sd = path.join(dir, 'sting'); fs.mkdirSync(sd, { recursive: true });
    await page.setContent(stingHtml(A, o), { waitUntil: 'load', timeout: 10000 }).catch(() => {});
    const n = Math.round(STING_S * FPS);
    for (let f = 0; f < n; f++) {
      await page.evaluate(t => window.setT && window.setT(t), f / FPS);
      await page.screenshot({ path: path.join(sd, 'f' + String(f).padStart(3, '0') + '.jpg'), type: 'jpeg', quality: 92 });
    }
    const out = path.join(dir, 'sting.mp4'), tmp = path.join(dir, 'sting.tmp.mp4');
    await run('ffmpeg', ['-y', '-framerate', String(FPS), '-i', path.join(sd, 'f%03d.jpg'), '-vf', `format=yuv420p,fade=t=out:st=${(STING_S - 0.3).toFixed(2)}:d=0.3`, '-r', String(FPS), '-c:v', 'libx264', '-crf', '20', '-preset', 'veryfast', '-pix_fmt', 'yuv420p', tmp]);
    fs.renameSync(tmp, out); return out;
  }

  // ── v1.3.0: AUTOMATISCHE STEMCONTROLE (ASR) ───────────────────────────────────────────────
  //   Elke stemopname wordt uitgeschreven (OpenAI-transcriptie, Nederlands) en woord voor woord vergeleken met de
  //   bedoelde spreektekst. Score = gedeelde woorden (LCS) / max(lengte). Blokken onder EWB_ASR_DREMPEL (0,92)
  //   komen met de verschillen in de vetomail. Uit te schakelen met EWB_ASR=uit. Model: EWB_ASR_MODEL.
  const ASR_DREMPEL = () => Math.min(1, Math.max(0.5, +process.env.EWB_ASR_DREMPEL || 0.92));
  const CIJFER = { nul: '0', één: '1', twee: '2', drie: '3', vier: '4', vijf: '5', zes: '6', zeven: '7', acht: '8', negen: '9', tien: '10', elf: '11', twaalf: '12', dertien: '13', veertien: '14', vijftien: '15', twintig: '20', dertig: '30', veertig: '40', vijftig: '50', zestig: '60', zeventig: '70', tachtig: '80', negentig: '90', honderd: '100' };
  const AFK = { mm: 'millimeter', km: 'kilometer', kwh: 'kilowattuur', mwh: 'megawattuur', gwh: 'gigawattuur', gw: 'gigawatt', mw: 'megawatt', kw: 'kilowatt', u: 'uur', eur: 'euro' }; // afkortingen die de transcriptie schrijft
  function asrWoorden(t) {
    return String(t || '').toLowerCase().replace(/energie[\s-]*[ck]ompas/g, 'energiecompas').replace(/één/g, '__1__').normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/__1__/g, ' 1 ')
      .replace(/(\d)[.,](\d)/g, '$1komma$2').replace(/(\d)\s*%/g, '$1 procent').replace(/€/g, ' euro ')
      .replace(/[«»"“”„'’`()\[\]:;!?.,–—\-\/]/g, ' ').split(/\s+/).filter(Boolean)
      .map(w => CIJFER[w] || AFK[w] || w);
  }
  function asrSamen(x, ref) { // samenstellingen die de transcriptie splitst («megawatt uur») terug samenvoegen
    const set = new Set(ref), out = [];
    for (let i = 0; i < x.length; i++) {
      if (i + 2 < x.length && set.has(x[i] + x[i + 1] + x[i + 2]) && !set.has(x[i])) { out.push(x[i] + x[i + 1] + x[i + 2]); i += 2; continue; }
      if (i + 1 < x.length && set.has(x[i] + x[i + 1]) && !set.has(x[i])) { out.push(x[i] + x[i + 1]); i += 1; continue; }
      out.push(x[i]);
    }
    return out;
  }
  function asrVergelijk(verwacht, gehoord) {
    let a = asrWoorden(verwacht), b = asrWoorden(gehoord);
    b = asrSamen(b, a); a = asrSamen(a, b);
    const n = a.length, m = b.length, L = Array.from({ length: n + 1 }, () => new Uint16Array(m + 1));
    for (let i = n - 1; i >= 0; i--) for (let j = m - 1; j >= 0; j--) L[i][j] = a[i] === b[j] ? L[i + 1][j + 1] + 1 : Math.max(L[i + 1][j], L[i][j + 1]);
    const weg = [], extra = []; let i = 0, j = 0;
    while (i < n && j < m) { if (a[i] === b[j]) { i++; j++; } else if (L[i + 1][j] >= L[i][j + 1]) weg.push(a[i++]); else extra.push(b[j++]); }
    while (i < n) weg.push(a[i++]); while (j < m) extra.push(b[j++]);
    return { score: Math.round(L[0][0] / Math.max(1, n, m) * 1000) / 1000, weg, extra };
  }
  async function asrTranscribeer(pad) {
    const fd = new FormData();
    fd.append('file', new Blob([fs.readFileSync(pad)], { type: 'audio/mpeg' }), path.basename(pad));
    fd.append('model', process.env.EWB_ASR_MODEL || 'gpt-4o-transcribe'); fd.append('language', _asrTaal || 'nl'); fd.append('response_format', 'json');
    const r = await fetch('https://api.openai.com/v1/audio/transcriptions', { method: 'POST', headers: { Authorization: `Bearer ${process.env.OPENAI_API_KEY}` }, body: fd });
    if (!r.ok) throw new Error('asr ' + r.status + ' ' + (await r.text()).slice(0, 200));
    return ((await r.json()).text || '').trim();
  }
  // items: [{ blok, verwacht, pad }] → { score, drempel, blokken: [{ blok, score, verwacht, gehoord, weg, extra, ok }], fout? }
  async function asrControle(items) {
    if (process.env.EWB_ASR === 'uit' || !process.env.OPENAI_API_KEY || !items.length) return null;
    try {
      const drempel = ASR_DREMPEL();
      const blokken = await Promise.all(items.map(async it => {
        try { const gehoord = await asrTranscribeer(it.pad); const v = asrVergelijk(it.verwacht, gehoord); return { blok: it.blok, score: v.score, verwacht: it.verwacht, gehoord, weg: v.weg, extra: v.extra, ok: v.score >= drempel }; }
        catch (e) { return { blok: it.blok, score: null, verwacht: it.verwacht, gehoord: null, fout: e.message, ok: false }; }
      }));
      const sc = blokken.filter(b => b.score != null), som = sc.reduce((a, b) => a + b.score * asrWoorden(b.verwacht).length, 0), w = sc.reduce((a, b) => a + asrWoorden(b.verwacht).length, 0);
      return { score: w ? Math.round(som / w * 1000) / 1000 : null, drempel, blokken, afwijkend: blokken.filter(b => !b.ok).length };
    } catch (e) { log('asr fout:', e.message); return { fout: e.message }; }
  }
  function asrHtml(asr) {
    if (!asr) return '';
    if (asr.fout) return `<div style="background:#fdecea;border:1px solid #f5c2c0;border-radius:8px;padding:12px 16px;margin:14px 0;font-size:13px"><b>Stemcontrole niet gelukt</b> — ${esc(asr.fout)}. Beluister de video volledig.</div>`;
    const ok = !asr.afwijkend, kleur = ok ? '#e6f6ec' : '#fff4e5', rand = ok ? '#9ad7b0' : '#f0a500';
    const rij = b => `<li style="margin:6px 0"><b>${esc(b.blok)}</b> — ${b.score != null ? Math.round(b.score * 100) + ' %' : 'fout'}${b.fout ? ` (${esc(b.fout)})` : ''}<br><span style="color:#54617a">bedoeld:</span> ${esc(b.verwacht)}<br><span style="color:#54617a">gehoord:</span> ${esc(b.gehoord || '—')}${b.weg && b.weg.length ? `<br><span style="color:#b42318">niet gehoord:</span> ${esc(b.weg.join(' '))}` : ''}${b.extra && b.extra.length ? `<br><span style="color:#b42318">extra/anders:</span> ${esc(b.extra.join(' '))}` : ''}</li>`;
    return `<div style="background:${kleur};border:1px solid ${rand};border-radius:8px;padding:12px 16px;margin:14px 0;font-size:13px;line-height:1.45"><b>Automatische stemcontrole</b> — ${Math.round((asr.score || 0) * 100)} % overeenkomst met de tekst${ok ? ', geen afwijkende blokken.' : `, <b>${asr.afwijkend} blok(ken) onder ${Math.round(asr.drempel * 100)} %</b>: herbeluister die zeker.`}${ok ? '' : `<ul style="padding-left:18px;margin:8px 0 0">${asr.blokken.filter(b => !b.ok).map(rij).join('')}</ul>`}<div style="color:#7b8794;font-size:11px;margin-top:6px">Machinale controle: vangt overgeslagen of verkeerd uitgesproken woorden, niet de klank of intonatie. Herbeluisteren blijft nodig, vooral titels en overgangen.</div></div>`;
  }

  // ── render ─────────────────────────────────────────────────────────────────────────────────
  async function render(d, A, script, dir) {
    const puppeteer = require('puppeteer-core');
    const browser = await puppeteer.launch({ executablePath: process.env.PUPPETEER_EXECUTABLE_PATH || '/usr/bin/chromium', args: ['--no-sandbox', '--disable-dev-shm-usage', '--font-render-hinting=none'] });
    const segs = [], audios = [], asrItems = []; let metStem = null, ttsFout = null, stingMp4 = null;
    try {
      const page = await browser.newPage(); await page.setViewport({ width: W, height: H });
      let i = 0;
      const spreekVorm = t => t.replace(/\b(\d{1,2})u\b/g, '$1 uur').replace(/\b(\d{1,2}) uur en (\d{1,2}) uur\b/g, '$1 en $2 uur');
      for (const sc of script) {
        // v1.0.2: één stemopname per BLOK (natuurlijker intonatie dan per zin); de zinnen krijgen elk een deel van
        //   de blokduur volgens hun lengte. sc.naloop = stilstaand beeld na de stem (eindbeeld).
        const spreek = sc.zinnen.map(spreekVorm);
        const lens = spreek.map(t => Math.max(8, t.length)); const somLen = lens.reduce((a, b) => a + b, 0);
        let blokDur = spreek.reduce((a, t) => a + Math.max(2.4, t.split(/\s+/).length / 2.8 + 0.5), 0); // leestempo zonder stem
        let audio = null;
        if (metStem !== false) {
          try {
            const ap = path.join(dir, 'blok' + String(i).padStart(3, '0') + '.mp3');
            if (await tts(spreek.join(' '), ap, ROL[sc.id] || 'hoofd')) {
              metStem = true;
              const tempo = Math.min(1.3, Math.max(1, +process.env.EWB_TEMPO || 1.22));
              if (tempo !== 1) { const ap2 = ap.replace('.mp3', '.t.mp3'); await run('ffmpeg', ['-y', '-i', ap, '-filter:a', `atempo=${tempo}`, ap2]); fs.renameSync(ap2, ap); }
              blokDur = (await duur(ap)) + 0.35; audio = ap; asrItems.push({ blok: sc.titel || sc.id, verwacht: spreek.join(' '), pad: ap });
            } else metStem = false;
          } catch (e) { ttsFout = e.message; metStem = false; log('tts fout → zonder stem:', e.message); }
        }
        if (metStem === false && audios.length) audios.length = 0; // consistent: geen half-stem
        const totaal = blokDur + (sc.naloop || 0);
        if (audio) audios.push({ ap: audio, dur: totaal });
        for (let z = 0; z < sc.zinnen.length; z++) {
          const toon = sc.geenCaption ? '' : ((sc.tekst && sc.tekst[z]) || sc.zinnen[z]);
          const nm = String(i).padStart(3, '0');
          let dur = blokDur * lens[z] / somLen; if (z === sc.zinnen.length - 1) dur += (sc.naloop || 0);
          await page.setContent(sceneHtml(sc, A, d, toon, metStem === true), { waitUntil: 'load', timeout: 10000 }).catch(() => {});
          const png = path.join(dir, nm + '.png');
          await page.screenshot({ path: png, type: 'png' });
          if (z === 0 && sc.id === 'intro') await page.screenshot({ path: path.join(dir, 'poster.jpg'), type: 'jpeg', quality: 88 });
          segs.push({ png, dur, nm, fadeIn: z === 0, blok: sc.id });
          i++;
        }
      }
      try { stingMp4 = await renderSting(page, A, dir); } catch (e) { log('sting fout → zonder:', e.message); stingMp4 = null; }
    } finally { await browser.close().catch(() => {}); }
    // segmenten (zelfde encoder-instellingen), concat, audio
    const lijst = []; const S = stingMp4 ? STING_S : 0;
    if (stingMp4) lijst.push(`file '${stingMp4}'`);
    for (const s of segs) {
      const out = path.join(dir, s.nm + '.mp4'), tmp = path.join(dir, s.nm + '.tmp.mp4');
      const vf = `format=yuv420p,loop=-1:1,trim=duration=${s.dur.toFixed(3)}${s.fadeIn ? ',fade=t=in:st=0:d=0.35' : ''},setpts=PTS-STARTPTS`;
      await run('ffmpeg', ['-y', '-framerate', String(FPS), '-i', s.png, '-vf', vf, '-r', String(FPS), '-c:v', 'libx264', '-crf', '20', '-preset', 'veryfast', '-pix_fmt', 'yuv420p', tmp]);
      fs.renameSync(tmp, out); lijst.push(`file '${out}'`);
    }
    const lf = path.join(dir, 'lijst.txt'); fs.writeFileSync(lf, lijst.join('\n'));
    const stil = path.join(dir, 'video_stil.mp4');
    await run('ffmpeg', ['-y', '-f', 'concat', '-safe', '0', '-i', lf, '-c', 'copy', stil]);
    const eind = path.join(dir, 'video.mp4');
    const T = S + segs.reduce((a, s) => a + s.dur, 0);
    const stemOk = metStem && audios.length === script.length;
    let wav = null;
    if (stemOk) {
      // audio per blok, opgevuld tot de blokduur (incl. naloop)
      const al = [];
      for (const a of audios) { const o = a.ap.replace('.mp3', '.wav'); await run('ffmpeg', ['-y', '-i', a.ap, '-af', `apad,atrim=0:${a.dur.toFixed(3)}`, '-ar', '44100', '-ac', '2', o]); al.push(`file '${o}'`); }
      const af = path.join(dir, 'alijst.txt'); fs.writeFileSync(af, al.join('\n'));
      const ruw = path.join(dir, 'stem_ruw.wav'); await run('ffmpeg', ['-y', '-f', 'concat', '-safe', '0', '-i', af, '-c', 'copy', ruw]);
      // v1.0.13: stem op vaste luidheid (-16 LUFS, broadcast/social-standaard), zodat de jingle er steeds onder blijft
      wav = path.join(dir, 'stem.wav'); await run('ffmpeg', ['-y', '-i', ruw, '-af', 'loudnorm=I=-16:TP=-1.5:LRA=11', '-ar', '44100', '-ac', '2', wav]);
    }
    const muziek = fs.existsSync(JINGLE_BEGIN) && fs.existsSync(JINGLE_EINDE) && process.env.EWB_JINGLE !== 'uit';
    if (wav || muziek) {
      const inp = ['-y', '-i', stil];
      inp.push(...(wav ? ['-i', wav] : ['-f', 'lavfi', '-t', T.toFixed(3), '-i', 'anullsrc=r=44100:cl=stereo']));
      let fc = `[1:a]aformat=sample_rates=44100:channel_layouts=stereo,adelay=${Math.round(S * 1000)}|${Math.round(S * 1000)},apad,atrim=0:${T.toFixed(3)}[v]`, mix = '[v]', k = 1;
      if (muziek) {
        const naloop = (script[script.length - 1].naloop || 0), eStart = Math.max(0, T - 5.5), stemEind = T - naloop;
        inp.push('-i', JINGLE_BEGIN, '-i', JINGLE_EINDE);
        const s0 = Math.max(0.5, S - 0.3);
        const JV = Math.min(1, Math.max(0.05, +process.env.EWB_JINGLE_VOLUME || 0.45)); // v1.0.13: jingle duidelijk zachter dan de stem
        fc += `;[2:a]aformat=sample_rates=44100:channel_layouts=stereo,volume=eval=frame:volume='${JV}*if(lt(t,${s0.toFixed(2)}),1,max(0.18,1-(t-${s0.toFixed(2)})/0.6*0.82))'[b]`;
        fc += `;[3:a]aformat=sample_rates=44100:channel_layouts=stereo,adelay=${Math.round(eStart * 1000)}|${Math.round(eStart * 1000)},volume=eval=frame:volume='${JV}*if(lt(t,${stemEind.toFixed(2)}),0.3,min(1,0.3+(t-${stemEind.toFixed(2)})/0.4*0.7))'[e]`;
        mix += '[b][e]'; k = 3;
      }
      fc += k > 1 ? `;${mix}amix=inputs=${k}:duration=first:normalize=0,alimiter=limit=0.95[a]` : `;[v]anull[a]`;
      await run('ffmpeg', [...inp, '-filter_complex', fc, '-map', '0:v', '-map', '[a]', '-c:v', 'copy', '-c:a', 'aac', '-b:a', '160k', '-t', T.toFixed(3), '-movflags', '+faststart', eind]);
    } else {
      await run('ffmpeg', ['-y', '-i', stil, '-c', 'copy', '-movflags', '+faststart', eind]);
    }
    const asr = stemOk ? await asrControle(asrItems) : null;
    return { video: eind, poster: path.join(dir, 'poster.jpg'), duur: T, metStem: !!stemOk, ttsFout, jingle: muziek, sting: !!stingMp4, asr };
  }

  // ── mail (Brevo) ───────────────────────────────────────────────────────────────────────────
  async function brevo(pad, method, body) {
    const r = await fetch('https://api.brevo.com/v3' + pad, { method, headers: { 'api-key': process.env.BREVO_API_KEY || '', accept: 'application/json', 'content-type': 'application/json' }, body: body ? JSON.stringify(body) : undefined });
    const t = await r.text(); let j = null; try { j = t ? JSON.parse(t) : null; } catch (_) {}
    if (!r.ok) throw new Error(`brevo ${pad} ${r.status} ${t.slice(0, 300)}`);
    return j;
  }
  const afzender = () => ({ name: 'Energie-Compas', email: (process.env.BREVO_SENDER || '').replace(/^.*<|>.*$/g, '').trim() });
  function mailHtml(dag, A, metStop, link) {   // v1.3.3: link = waar poster en knop naartoe gaan (controlemail: voorvertoning van deze aflevering)
    const zinnen = (dag.script || []).flatMap(s => (s.tekst || s.zinnen).map(z => `<p style="margin:0 0 10px;font-size:15px;line-height:1.5">${esc(z)}</p>`)).join('');
    return `<div style="font-family:Arial,sans-serif;max-width:600px;margin:0 auto;color:#1b2a3d">
<p style="font-size:13px;color:#05B050;letter-spacing:1px;text-transform:uppercase;margin:18px 0 4px">Energieweerbericht · voor ${esc(datumLang(dag.doel || plusDag(dag.datum, 1)))}</p>
<a href="${esc(link || PUBLIC_BASE)}"><img src="${esc(dag.poster_url)}" alt="Bekijk de video" style="width:100%;border-radius:10px;display:block"></a>
<p style="text-align:center;margin:14px 0 20px"><a href="${esc(link || PUBLIC_BASE)}" style="background:#05B050;color:#fff;padding:12px 22px;border-radius:6px;text-decoration:none;font-weight:bold">▶ Bekijk de video (${nl0(dag.duur || 0)} s)</a></p>
${zinnen}
${metStop || ''}
<p style="font-size:12px;color:#7b8794;border-top:1px solid #e5e9ef;padding-top:12px;margin-top:20px">Energie-Compas · een dienst van Fluctus.net CVSO · BE 0757 494 180${dag.metStem ? ' · De stem in de video is gegenereerd met AI.' : ''}<br>Bronnen: Elia Open Data, ENTSO-E/Energy-Charts, Open-Meteo, GIE AGSI+, TTF via Yahoo Finance.${dag.fotos && dag.fotos.length ? '<br>' + fotoCreditHtml(dag.fotos) + '.' : ''}</p></div>`;
  }
  async function vetomail(dag) {
    const to = (opt.reviewTo || process.env.EWB_REVIEW_TO || process.env.AUDIT_MAIL_TO || '').split(',').map(s => s.trim()).filter(Boolean);
    if (!to.length || !process.env.BREVO_API_KEY) { log('vetomail: geen ontvanger of BREVO_API_KEY'); return false; }
    const stop = `${API_BASE}/api/ewb/stop?d=${dag.datum}&s=${sign('stop|' + dag.datum)}`;
    const mode = MODE();
    const knop = `<div style="background:#fff4e5;border:1px solid #f0a500;border-radius:8px;padding:14px 16px;margin:18px 0"><b>Controle vóór publicatie</b> — ${mode === 'aan' ? 'gaat om 18u50 automatisch uit naar de website en de mailinglijst, en morgen om 7u30 naar LinkedIn' : 'PROEFMODUS (EWB_MODE=' + esc(mode) + '): niets wordt publiek gezet'}.<br>${dag.fouten && dag.fouten.length ? `<span style="color:#b42318">Ontbrekende bronnen: ${esc(dag.fouten.join('; '))}</span><br>` : ''}<a href="${esc(dag.video_url)}">Video openen</a> · <a href="${esc(stop)}" style="color:#b42318;font-weight:bold">⛔ Tegenhouden</a></div>`;
    await brevo('/smtp/email', 'POST', { sender: afzender(), to: to.map(email => ({ email })), subject: `Controle energieweerbericht voor ${datumLang(dag.doel || plusDag(dag.datum, 1))}${mode === 'aan' ? ' — publicatie 18u50' : ' (proef)'}`, htmlContent: mailHtml(dag, null, asrHtml(dag.asr) + knop, `${PUBLIC_BASE}?d=${dag.datum}&preview=1&s=${sign('preview')}`) });   // v1.3.3 (Johan 18-11): de controlemail opent de voorvertoning (vóór 18u50 / in proefmodus stond op de publieke pagina nog niets)
    return true;
  }
  async function lijstId() {
    const st = await state(); if (st.lijst_id) return st.lijst_id;
    const f = await brevo('/contacts/folders?limit=1&offset=0', 'GET');
    let folderId = f && f.folders && f.folders[0] && f.folders[0].id;
    if (!folderId) folderId = (await brevo('/contacts/folders', 'POST', { name: 'Energie-Compas' })).id;
    st.lijst_id = (await brevo('/contacts/lists', 'POST', { name: 'Energieweerbericht', folderId })).id; await bewaarState();
    return st.lijst_id;
  }
  async function syncAdviseurs() {
    const st = await state(); const lid = await lijstId(); st.adviseurs = st.adviseurs || [];
    const prof = await jget(`${SB}/rest/v1/profiles?select=auth_uid,role`, { headers: sbH() });
    const uids = new Set(prof.filter(p => ['seller', 'manager'].includes(p.role) && p.auth_uid).map(p => p.auth_uid));
    const users = await jget(`${SB}/auth/v1/admin/users?per_page=1000`, { headers: sbH() });
    let n = 0;
    for (const u of (users.users || [])) {
      if (!uids.has(u.id) || !u.email || st.adviseurs.includes(u.email.toLowerCase())) continue;
      try { await brevo('/contacts', 'POST', { email: u.email, listIds: [lid], updateEnabled: true, attributes: { BRON: 'adviseur' } }); st.adviseurs.push(u.email.toLowerCase()); n++; } catch (e) { log('adviseur', e.message); }
    }
    if (n) await bewaarState();
    return n;
  }
  async function campagne(dag) {
    const lid = await lijstId();
    const html = mailHtml(dag, null, `<p style="font-size:15px;margin:16px 0"><b>Wil je weten wat dit voor jouw bedrijf betekent?</b> Mail je energiefactuur naar <a href="${esc(MAILTO)}">${CTA_MAIL}</a> en je krijgt een analyse op maat.</p><p style="text-align:center"><a href="${esc(MAILTO)}" style="background:#14203a;color:#fff;padding:12px 22px;border-radius:6px;text-decoration:none;font-weight:bold">✉ Mail staat klaar — voeg je factuur toe</a></p>`)
      + `<p style="font-size:11px;color:#9aa5b1;text-align:center">Je ontvangt dit omdat je je inschreef of adviseur bent bij Energie-Compas. <a href="{{ unsubscribe }}">Uitschrijven</a></p>`;
    const c = await brevo('/emailCampaigns', 'POST', { name: `Energieweerbericht ${dag.datum}`, subject: `⚡ Energieweerbericht voor ${datumLang(dag.doel || plusDag(dag.datum, 1))}`, sender: afzender(), htmlContent: html, recipients: { listIds: [lid] } });
    await brevo(`/emailCampaigns/${c.id}/sendNow`, 'POST');
    return c.id;
  }

  // ── LinkedIn ───────────────────────────────────────────────────────────────────────────────
  const LI_VER = () => process.env.LINKEDIN_VERSION || '202510';
  const liRedirect = () => `${API_BASE}/api/ewb/linkedin/callback`;
  async function liToken() { const t = await sbGetJson('ewb-priv', 'linkedin.json'); return t && t.access_token && Date.now() < t.verloopt ? t : null; }
  async function liPost(dag) {
    const t = await liToken(); if (!t) throw new Error('LinkedIn niet gekoppeld of token verlopen');
    const H = { Authorization: `Bearer ${t.access_token}`, 'LinkedIn-Version': LI_VER(), 'X-Restli-Protocol-Version': '2.0.0', 'content-type': 'application/json' };
    const buf = fs.readFileSync(dag._video_lokaal);
    const init = await jget('https://api.linkedin.com/rest/videos?action=initializeUpload', { method: 'POST', headers: H, body: JSON.stringify({ initializeUploadRequest: { owner: t.urn, fileSizeBytes: buf.length, uploadCaptions: false, uploadThumbnail: false } }) });
    const v = init.value; const etags = [];
    for (const ins of v.uploadInstructions) {
      const r = await fetch(ins.uploadUrl, { method: 'PUT', headers: { 'content-type': 'application/octet-stream' }, body: buf.subarray(ins.firstByte, ins.lastByte + 1) });
      if (!r.ok) throw new Error('LinkedIn upload ' + r.status); etags.push(r.headers.get('etag'));
    }
    const f = await fetch('https://api.linkedin.com/rest/videos?action=finalizeUpload', { method: 'POST', headers: H, body: JSON.stringify({ finalizeUploadRequest: { video: v.video, uploadToken: v.uploadToken || '', uploadedPartIds: etags } }) });
    if (!f.ok) throw new Error('LinkedIn finalize ' + f.status + ' ' + (await f.text()).slice(0, 200));
    for (let i = 0; i < 24; i++) { // wachten op verwerking (max ± 2 min)
      const s = await jget(`https://api.linkedin.com/rest/videos/${encodeURIComponent(v.video)}`, { headers: H }).catch(() => null);
      if (s && s.status === 'AVAILABLE') break; if (s && s.status === 'PROCESSING_FAILED') throw new Error('LinkedIn verwerking mislukt');
      await new Promise(r => setTimeout(r, 5000));
    }
    const m = dag.script.find(s => s.id === 'actie');
    const tekst = `⚡ Energieweerbericht voor ${datumLang(dag.doel || plusDag(dag.datum, 1))}\n\n${(m && m.zinnen[0]) || ''}\n\nWil je weten wat dit voor jouw bedrijf betekent? Mail je energiefactuur naar ${CTA_MAIL} en je krijgt een persoonlijke voorspelling.\n\nZondag tot vrijdag om 18u50: ${PUBLIC_BASE}\n\n#energie #stroomprijs #NetBeterGebruiken${dag.metStem ? '\n(Stem gegenereerd met AI.)' : ''}${dag.fotos && dag.fotos.length ? '\n' + (dag.fotos.length > 1 ? 'Foto’s: ' : 'Foto: ') + dag.fotos.map(f => f.naam).join(', ') + ' op Unsplash' : ''}`;
    const p = await fetch('https://api.linkedin.com/rest/posts', { method: 'POST', headers: H, body: JSON.stringify({ author: t.urn, commentary: tekst.replace(/([\\|{}@\[\]()<>#*_~])/g, '\\$1'), visibility: 'PUBLIC', distribution: { feedDistribution: 'MAIN_FEED', targetEntities: [], thirdPartyDistributionChannels: [] }, content: { media: { title: `Energieweerbericht ${datumLang(dag.datum)}`, id: v.video } }, lifecycleState: 'PUBLISHED', isReshareDisabledByAuthor: false }) });
    if (!p.ok) throw new Error('LinkedIn post ' + p.status + ' ' + (await p.text()).slice(0, 300));
    return p.headers.get('x-restli-id') || 'ok';
  }

  // ── dagelijkse keten ───────────────────────────────────────────────────────────────────────
  let bezig = false;
  async function genereer(datum, { force = false } = {}) {
    const st = await state(); if (bezig) throw new Error('al bezig');
    if (st.dagen[datum] && st.dagen[datum].video_url && !force) return st.dagen[datum];
    bezig = true; const t0 = Date.now();
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ewb-'));
    try {
      const d = await haalData(datum);
      const vorigeDatum = Object.keys(st.dagen).filter(k => k < datum).sort().pop();
      if (d.gas && d.gas.ttf && d.gas.ttf.prijs) { st.ttf = st.ttf || {}; st.ttf[datum] = d.gas.ttf.prijs; }
      if (d.gasHist && d.gasHist.length && st.ttf) { // maanden na de laatste IMF-maand aanvullen met het gemiddelde van de eigen dagwaarden
        const laatste = d.gasHist[d.gasHist.length - 1].m, per = {};
        for (const [dg, v] of Object.entries(st.ttf)) { const m = dg.slice(0, 7); if (m > laatste) (per[m] = per[m] || []).push(v); }
        for (const m of Object.keys(per).sort()) d.gasHist.push({ m, v: Math.round(per[m].reduce((a, b) => a + b, 0) / per[m].length * 10) / 10, bron: 'ttf' });
      }
      const A = analyse(d, vorigeDatum ? st.dagen[vorigeDatum].kern : null);
      A.weerFoto = await weerFoto(weerType((A.weerM || A.weerV) && (A.weerM || A.weerV).code), datum);
      A.themaFoto = A.verhaal && A.verhaal !== 'weer' ? await weerFoto(null, datum, A.verhaal) : null;
      A.adviesFoto = await weerFoto(null, datum, A.negatief && A.negatief.length ? 'adviesZon' : 'advies');
      try { A.qr = await require('qrcode').toDataURL(MAILTO, { margin: 1, width: 340, errorCorrectionLevel: 'L' }); } catch (e) { log('qr:', e.message); }
      _stemmen = stemmenVoor(datum);
      const script = maakScript(A);
      const r = await render(d, A, script, dir);
      const v = `${datum}/video.mp4`, po = `${datum}/poster.jpg`;
      await sbPut('ewb', v, fs.readFileSync(r.video), 'video/mp4');
      await sbPut('ewb', po, fs.readFileSync(r.poster), 'image/jpeg');
      const dag = { datum, doel: A.doel, asr: r.asr || null, versie: EWB_VERSIE, gegenereerd: new Date().toISOString(), duur: r.duur, metStem: r.metStem, stem: r.metStem ? _stemmen : null, ttsFout: r.ttsFout || undefined,
        video_url: publiekeUrl(v) + '?v=' + Date.now(), poster_url: publiekeUrl(po) + '?v=' + Date.now(), script, fouten: d.fouten, fotos: fotoLijst(A),   // v1.4.0: Unsplash-vermelding
        kern: { editie: A.editie, doel: A.doel, gemM: A.gemM, gemV: A.gemV, richtingMorgen: A.richtingMorgen, goedkoop: A.goedkoop, duur: A.duur, negatief: A.negatief, week: A.week, mix: A.mix, netImport: A.netImport, gas: A.gas, check: A.check, verhaal: A.verhaal, pVandaag: A.pVandaag, weerV: A.weerV },
        status: (st.dagen[datum] && st.dagen[datum].status) || 'klaar' };
      if (force && dag.status === 'tegengehouden') dag.status = 'klaar';
      { const oud = st.dagen[datum];   // v1.4.1: publicatie- en LinkedIn-status van de vorige versie van deze dag behouden
        if (oud) for (const k of ['gepubliceerd', 'publicatie', 'li_gepost', 'li_tijd', 'li_fout', 'li_pogingen', 'li_fout_n3']) if (oud[k] != null && dag[k] == null) dag[k] = oud[k];
        if (oud && oud.gepubliceerd) dag.status = 'gepubliceerd'; }
      st.dagen[datum] = dag; await bewaarState();
      dag._video_lokaal = r.video;
      try { if (await vetomail(dag)) { dag.vetomail = new Date().toISOString(); } } catch (e) { log('vetomail fout:', e.message); dag.vetomail_fout = e.message; }
      _laatsteVideo = { datum, pad: r.video, dir };
      await bewaarState();
      log(`gegenereerd ${datum} in ${Math.round((Date.now() - t0) / 1000)} s, ${nl0(r.duur)} s video, stem=${r.metStem}, fouten=${d.fouten.length}`);
      return dag;
    } catch (e) { fs.rmSync(dir, { recursive: true, force: true }); throw e; }
    finally { bezig = false; }
  }
  let _laatsteVideo = null;
  async function publiceer(datum) {
    const st = await state(); const dag = st.dagen[datum];
    if (!dag || !dag.video_url) throw new Error('geen video voor ' + datum);
    if (dag.status === 'tegengehouden') return { overgeslagen: 'tegengehouden' };
    if (dag.gepubliceerd) return { al: dag.gepubliceerd };
    const res = { web: true };
    dag.status = 'gepubliceerd'; dag.gepubliceerd = new Date().toISOString(); st.vandaag = datum; await bewaarState();
    try { res.adviseurs_nieuw = await syncAdviseurs(); } catch (e) { res.adviseurs_fout = e.message; }
    try { res.campagne = await campagne(dag); } catch (e) { res.campagne_fout = e.message; }
    res.linkedin = 'volgende ochtend 7u30';
    dag.publicatie = res; await bewaarState();
    log('gepubliceerd', datum, JSON.stringify(res));
    return res;
  }
  async function liVolgendeOchtend(dag) {
    const st = await state(); const d = st.dagen[dag.datum];
    const p = path.join(os.tmpdir(), `ewb-${dag.datum}.mp4`);
    try {
      if (!fs.existsSync(p)) { const r = await fetch(d.video_url); if (!r.ok) throw new Error('video ' + r.status); fs.writeFileSync(p, Buffer.from(await r.arrayBuffer())); }
      d._video_lokaal = p; d.li_gepost = await liPost(d); d.li_tijd = new Date().toISOString(); delete d.li_fout;
    } catch (e) { d.li_fout = e.message; d.li_pogingen = (d.li_pogingen || 0) + 1; if (d.li_pogingen >= 3) d.li_fout_n3 = true; throw e; }
    finally { delete d._video_lokaal; await bewaarState(); }
    log('linkedin gepost', dag.datum, d.li_gepost);
    return d.li_gepost;
  }
  async function liHerinnering() {
    const t = await sbGetJson('ewb-priv', 'linkedin.json'); if (!t || !t.verloopt) return;
    const dagen = (t.verloopt - Date.now()) / 864e5; const st = await state();
    if (dagen < 10 && st.li_herinnerd !== t.verloopt) {
      const to = (opt.reviewTo || process.env.EWB_REVIEW_TO || process.env.AUDIT_MAIL_TO || '').split(',').map(s => s.trim()).filter(Boolean);
      if (to.length) await brevo('/smtp/email', 'POST', { sender: afzender(), to: to.map(email => ({ email })), subject: `LinkedIn-koppeling energieweerbericht verloopt over ${Math.max(0, Math.round(dagen))} dagen`, htmlContent: `<p>De LinkedIn-koppeling verloopt over ${Math.round(dagen)} dagen. Eén klik om te verlengen:</p><p><a href="${API_BASE}/api/ewb/linkedin/start?s=${sign('li')}">LinkedIn opnieuw koppelen</a></p>` });
      st.li_herinnerd = t.verloopt; await bewaarState();
    }
  }
  // tik elke minuut
  let tikBezig = false;
  setInterval(async () => {
    if (tikBezig || MODE() === 'uit' || !SB || !SBK) return; tikBezig = true;
    try {
      // v1.1.0 avondeditie: zondag t.e.m. vrijdag genereren om 17:00 (day-ahead van morgen is dan gekend), vetomail,
      //   publicatie web + mail om 18:50; LinkedIn-post van die editie de volgende ochtend om 7:30 (beter bereik).
      const b = brussel(); const m = b.uur * 60 + b.min; const st = await state();
      if (b.wd !== 'Sat') {
        const dag = st.dagen[b.datum];
        if (m >= 17 * 60 && m < 18 * 60 + 45 && !(dag && dag.video_url) && !bezig) {
          const f = (st.pogingen = st.pogingen || {}); if ((f[b.datum] || 0) < 3) { f[b.datum] = (f[b.datum] || 0) + 1; await bewaarState(); await genereer(b.datum).catch(e => log('genereer fout:', e.message)); }
        }
        const klaar = st.dagen[b.datum];
        if (MODE() === 'aan' && klaar && klaar.video_url && !klaar.gepubliceerd && klaar.status !== 'tegengehouden') {
          const vetoTot = Date.parse(klaar.gegenereerd) + 15 * 60e3; // minstens 15 min tussen vetomail en publicatie
          if (m >= 18 * 60 + 50 && m < 23 * 60 && Date.now() >= vetoTot) await publiceer(b.datum).catch(e => log('publiceer fout:', e.message));
        }
      }
      const gist = st.dagen[plusDag(b.datum, -1)];
      if (MODE() === 'aan' && gist && gist.gepubliceerd && !gist.li_gepost && !gist.li_fout_n3 && m >= 7 * 60 + 30 && m < 12 * 60) {
        await liVolgendeOchtend(gist).catch(e => log('linkedin fout:', e.message));
      }
      if (b.uur === 9 && b.min === 0) await liHerinnering().catch(() => {});
    } catch (e) { log('tik:', e.message); } finally { tikBezig = false; }
  }, 60e3);

  // ── manager-check (Supabase-sessie) ────────────────────────────────────────────────────────
  async function isManager(req) {
    const tok = (req.headers.authorization || '').replace(/^Bearer\s+/i, ''); if (!tok) return false;
    try {
      const u = await jget(`${SB}/auth/v1/user`, { headers: { apikey: SBK, Authorization: `Bearer ${tok}` } });
      const p = await jget(`${SB}/rest/v1/profiles?select=role&auth_uid=eq.${u.id}`, { headers: sbH() });
      return p && p[0] && p[0].role === 'manager';
    } catch (_) { return false; }
  }
  const pagina = (titel, tekst) => `<!DOCTYPE html><html lang="nl"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>${esc(titel)}</title><body style="font-family:Arial,sans-serif;max-width:560px;margin:60px auto;padding:0 20px;color:#1b2a3d"><h2 style="color:#05B050">${esc(titel)}</h2><p>${tekst}</p><p><a href="${esc(PUBLIC_BASE)}">Naar het energieweerbericht</a></p></body></html>`;

  // ── routes ─────────────────────────────────────────────────────────────────────────────────
  app.get('/api/ewb/vandaag', async (req, res) => {
    try {
      const st = await state(); const mgr = !!req.headers.authorization && await isManager(req).catch(() => false); // v1.1.1: managers zien ook de nog niet gepubliceerde proefaflevering (energiemarkt-app)
      const pre = (req.query.preview && req.query.s === sign('preview')) || mgr;
      let datum = req.query.d && /^\d{4}-\d{2}-\d{2}$/.test(req.query.d) ? req.query.d : null;
      const ok = k => st.dagen[k] && st.dagen[k].video_url && (pre || st.dagen[k].gepubliceerd);
      if (!datum) datum = Object.keys(st.dagen).filter(ok).sort().pop();
      if (!datum || !ok(datum)) return res.json({ ok: false, reden: 'nog geen aflevering' });
      const dg = st.dagen[datum];
      res.set('cache-control', mgr ? 'private, no-store' : 'public, max-age=120');
      res.json({ ok: true, versie: EWB_VERSIE, datum, proef: !dg.gepubliceerd, titel: `Energieweerbericht voor ${datumLang(dg.doel || plusDag(datum, 1))}`, video: dg.video_url, poster: dg.poster_url, duur: dg.duur, metStem: dg.metStem, script: dg.script.map(s => ({ id: s.id, titel: s.titel, zinnen: s.tekst || s.zinnen })), kern: dg.kern, cta_mail: CTA_MAIL, cta_mailto: MAILTO,
        fotos: (dg.fotos || []).map(f => ({ naam: f.naam, profiel: f.profiel, foto: f.foto, rol: f.rol })), unsplash: UNSPLASH_LINK,   // v1.4.0: Unsplash-vermelding
        archief: Object.keys(st.dagen).filter(ok).sort().reverse().slice(0, 30) });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });
  app.get('/api/ewb/stop', async (req, res) => {
    const d = String(req.query.d || ''); if (!/^\d{4}-\d{2}-\d{2}$/.test(d) || req.query.s !== sign('stop|' + d)) return res.status(403).send(pagina('Ongeldige link', 'Deze link is niet (meer) geldig.'));
    const st = await state(); st.dagen[d] = st.dagen[d] || { datum: d };
    if (st.dagen[d].gepubliceerd) return res.send(pagina('Al gepubliceerd', `De aflevering van ${esc(datumLang(d))} is al om ${esc(st.dagen[d].gepubliceerd.slice(11, 16))} UTC gepubliceerd.`));
    st.dagen[d].status = 'tegengehouden'; st.dagen[d].tegengehouden = new Date().toISOString(); await bewaarState();
    res.send(pagina('Tegengehouden', `De aflevering van ${esc(datumLang(d))} wordt niet gepubliceerd. <a href="${API_BASE}/api/ewb/vrijgeven?d=${d}&s=${sign('vrij|' + d)}">Toch vrijgeven</a>`));
  });
  app.get('/api/ewb/vrijgeven', async (req, res) => {
    const d = String(req.query.d || ''); if (req.query.s !== sign('vrij|' + d)) return res.status(403).send(pagina('Ongeldige link', ''));
    const st = await state(); if (!st.dagen[d]) return res.status(404).send(pagina('Niet gevonden', ''));
    st.dagen[d].status = 'klaar'; await bewaarState();
    const r = MODE() === 'aan' ? await publiceer(d).catch(e => ({ fout: e.message })) : { proef: true };
    res.send(pagina('Vrijgegeven', `Aflevering ${esc(datumLang(d))}: ${esc(JSON.stringify(r))}`));
  });
  app.post('/api/ewb/run', async (req, res) => {
    if (!(await isManager(req))) return res.status(401).json({ error: 'Manager-login vereist' });
    try {
      const datum = (req.body && req.body.datum) || brussel().datum;
      const dag = await genereer(datum, { force: true });
      let pub = null; if (req.body && req.body.publiceer && MODE() === 'aan') pub = await publiceer(datum);
      res.json({ ok: true, datum, video: dag.video_url, duur: dag.duur, metStem: dag.metStem, stem: dag.stem, ttsFout: dag.ttsFout, fouten: dag.fouten, vetomail: !!dag.vetomail, asr: dag.asr ? { score: dag.asr.score, afwijkend: dag.asr.afwijkend, fout: dag.asr.fout, blokken: (dag.asr.blokken || []).map(b => ({ blok: b.blok, score: b.score, weg: b.weg, extra: b.extra })) } : null, preview: `${PUBLIC_BASE}?preview=1&s=${sign('preview')}`, publicatie: pub });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });
  app.get('/api/ewb/status', async (req, res) => {
    if (!(await isManager(req))) return res.status(401).json({ error: 'Manager-login vereist' });
    const st = await state(); const li = await sbGetJson('ewb-priv', 'linkedin.json');
    res.json({ versie: EWB_VERSIE, mode: MODE(), tts: process.env.TTS_PROVIDER || null, lijst_id: st.lijst_id || null, adviseurs: (st.adviseurs || []).length, linkedin: li ? { naam: li.naam, verloopt: new Date(li.verloopt).toISOString() } : null, dagen: Object.fromEntries(Object.entries(st.dagen).slice(-7).map(([k, v]) => [k, { status: v.status, duur: v.duur, gepubliceerd: v.gepubliceerd, publicatie: v.publicatie, fouten: v.fouten }])),
      linkedin_koppelen: process.env.LINKEDIN_CLIENT_ID ? `${API_BASE}/api/ewb/linkedin/start?s=${sign('li')}` : 'LINKEDIN_CLIENT_ID ontbreekt' });
  });
  // inschrijven (dubbele bevestiging)
  app.post('/api/ewb/inschrijven', async (req, res) => {
    try {
      const email = String((req.body && req.body.email) || '').trim().toLowerCase();
      if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) return res.status(400).json({ error: 'ongeldig e-mailadres' });
      const t = Buffer.from(JSON.stringify({ e: email, t: Date.now() })).toString('base64url');
      const link = `${API_BASE}/api/ewb/bevestig?t=${t}&s=${sign('ins|' + t)}`;
      await brevo('/smtp/email', 'POST', { sender: afzender(), to: [{ email }], subject: 'Bevestig je inschrijving op het energieweerbericht', htmlContent: `<div style="font-family:Arial,sans-serif;max-width:560px;color:#1b2a3d"><p>Bedankt voor je interesse in het dagelijkse energieweerbericht van Energie-Compas: elke avond (zondag tot vrijdag) om 18u50 stroomprijs, weer en markt voor de dag die komt.</p><p><a href="${link}" style="background:#05B050;color:#fff;padding:12px 20px;border-radius:6px;text-decoration:none;font-weight:bold">Ja, schrijf mij in</a></p><p style="font-size:12px;color:#7b8794">Heb je dit niet aangevraagd? Dan hoef je niets te doen.</p></div>` });
      res.json({ ok: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });
  app.get('/api/ewb/bevestig', async (req, res) => {
    const t = String(req.query.t || ''); if (req.query.s !== sign('ins|' + t)) return res.status(403).send(pagina('Ongeldige link', ''));
    try {
      const { e, t: ts } = JSON.parse(Buffer.from(t, 'base64url').toString());
      if (Date.now() - ts > 14 * 864e5) return res.send(pagina('Link verlopen', 'Schrijf je opnieuw in via de pagina.'));
      await brevo('/contacts', 'POST', { email: e, listIds: [await lijstId()], updateEnabled: true, attributes: { BRON: 'website' } });
      res.send(pagina('Ingeschreven', 'Je ontvangt het energieweerbericht voortaan van zondag tot vrijdag om 18u50.'));
    } catch (er) { res.status(500).send(pagina('Er liep iets mis', esc(er.message))); }
  });
  // LinkedIn OAuth
  app.get('/api/ewb/linkedin/start', (req, res) => {
    if (req.query.s !== sign('li')) return res.status(403).send(pagina('Ongeldige link', ''));
    if (!process.env.LINKEDIN_CLIENT_ID) return res.status(503).send(pagina('Niet ingesteld', 'LINKEDIN_CLIENT_ID ontbreekt op de server.'));
    const state_ = sign('listate|' + Math.floor(Date.now() / 6e5));
    res.redirect(`https://www.linkedin.com/oauth/v2/authorization?response_type=code&client_id=${encodeURIComponent(process.env.LINKEDIN_CLIENT_ID)}&redirect_uri=${encodeURIComponent(liRedirect())}&state=${state_}&scope=${encodeURIComponent('openid profile w_member_social')}`);
  });
  app.get('/api/ewb/linkedin/callback', async (req, res) => {
    try {
      const ok = [0, 1].some(i => req.query.state === sign('listate|' + (Math.floor(Date.now() / 6e5) - i)));
      if (!ok || !req.query.code) return res.status(403).send(pagina('Koppeling mislukt', esc(req.query.error_description || 'ongeldige state')));
      const body = new URLSearchParams({ grant_type: 'authorization_code', code: req.query.code, redirect_uri: liRedirect(), client_id: process.env.LINKEDIN_CLIENT_ID, client_secret: process.env.LINKEDIN_CLIENT_SECRET || '' });
      const tok = await jget('https://www.linkedin.com/oauth/v2/accessToken', { method: 'POST', headers: { 'content-type': 'application/x-www-form-urlencoded' }, body });
      const me = await jget('https://api.linkedin.com/v2/userinfo', { headers: { Authorization: `Bearer ${tok.access_token}` } });
      await sbPut('ewb-priv', 'linkedin.json', JSON.stringify({ access_token: tok.access_token, verloopt: Date.now() + (tok.expires_in || 5184000) * 1000, urn: `urn:li:person:${me.sub}`, naam: me.name || '', gekoppeld: new Date().toISOString() }), 'application/json');
      res.send(pagina('LinkedIn gekoppeld', `Het energieweerbericht post voortaan als ${esc(me.name || 'u')}. De koppeling blijft ${Math.round((tok.expires_in || 5184000) / 86400)} dagen geldig; tien dagen vooraf krijgt u een mail om te verlengen.`));
    } catch (e) { res.status(500).send(pagina('Koppeling mislukt', esc(e.message))); }
  });

  log(`gemonteerd v${EWB_VERSIE} (mode=${MODE()}, tts=${process.env.TTS_PROVIDER || 'geen'})`);
  // ═══ v1.2.0: UITLEGVIDEO VAN EEN APP (energiemarkt) ══════════════════════════════════════════
  //   De server opent de LIVE app in Chromium, zet per onderdeel een groene markering met donkere rand, maakt een
  //   schermafbeelding (1920×1080), spreekt de uitleg in (OpenAI, rol «gids») en monteert alles met ffmpeg.
  //   Opnieuw maken na een wijziging aan de app: POST /api/uitleg/energiemarkt/maak (manager).
  //   Resultaat: Supabase «ewb»/uitleg/<app>.mp4; GET /api/uitleg/<app> geeft de link (gebruikt door de app-modal).
  ROL_INSTR.gids = 'Je bent een vriendelijke Vlaamse productgids die een collega rustig en helder door een app leidt. Natuurlijk, warm en duidelijk, met korte pauzes tussen de zinnen. Nederlands met een Vlaamse tongval.';
  ROL_INSTR.docu = 'Je bent een professionele Vlaamse voice-over voor een bedrijfsfilm. Rustig, zelfzeker en helder; warm maar zakelijk. Duidelijke articulatie, natuurlijke klemtonen op de kernwoorden, korte pauzes tussen de zinnen, nooit gehaast. Nederlands met een lichte Vlaamse tongval, geen Nederlands accent. Lees uitsluitend de aangeleverde tekst voor, woord voor woord; voeg niets toe en laat niets weg.'; // v1.5.1: geen voorbeeldzinnen meer in de instructie (de stem las ze voor in andere blokken)
  ROL_INSTR.docu_fr = 'Tu es une voix off professionnelle pour un film d’entreprise belge. Calme, assurée et claire ; chaleureuse mais professionnelle. Articulation nette, accents naturels sur les mots clés, courtes pauses entre les phrases, jamais pressée. Français standard avec une légère touche belge. Les noms Energie-Compas, Energie-Bezoek, Lead Generator et MijnEC se prononcent tels quels.';
  ROL_INSTR.docu_de = 'Sie sind ein professioneller Off-Sprecher für einen Unternehmensfilm. Ruhig, selbstsicher und klar; warm, aber sachlich. Deutliche Artikulation, natürliche Betonung der Schlüsselwörter, kurze Pausen zwischen den Sätzen, nie gehetzt. Neutrales Hochdeutsch. Produktnamen wie Energie-Compas und Energie-Bezoek werden wie geschrieben ausgesprochen.';   // 1.17.0
  ROL_INSTR.docu_en = 'You are a professional voice-over for a corporate film. Calm, confident and clear; warm but businesslike. Crisp articulation, natural emphasis on key words, short pauses between sentences, never rushed. Neutral international English. The names Energie-Compas, Energie-Bezoek, Lead Generator and MijnEC are said as written.';
  // v1.14.0: «Energie-Compas» in een andere taal — zelfde beelden, vertaald via uitleg-ec-tr.js; link + QR naar het Bezoek in die taal
  const ecTaal = (lang) => ({
    naam: 'Energie-Compas', lang, sting: lang === 'fr' ? 'Explication' : (lang === 'de' ? 'Erklärung' : 'Explainer'),
    link: (process.env.UITLEG_EC_LINK || 'https://www.energie-compas.eu/bezoek') + '?lang=' + lang,
    rol: 'docu_' + lang, beweeg: true, poster: 0,
    stem: () => process.env['UITLEG_STEM_EC_' + lang.toUpperCase()] || process.env.UITLEG_STEM_EC || process.env.UITLEG_STEM_FLOWS || process.env.UITLEG_STEM || 'cedar',
    tempo: () => +process.env['UITLEG_TEMPO_EC_' + lang.toUpperCase()] || +process.env.UITLEG_TEMPO_EC || 1.05,
    beelden: async () => {
      const QR = require('qrcode');
      const link = (process.env.UITLEG_EC_LINK || 'https://www.energie-compas.eu/bezoek') + '?lang=' + lang;
      const qr = await QR.toDataURL(link, { margin: 1, width: 600, color: { dark: '#101a30', light: '#ffffff' } });
      return require('./uitleg-ec.js').beelden({ AB: (process.env.EWB_ASSET_BASE || 'https://app.energie-compas.eu').replace(/\/$/, ''), qr, link, lang });
    }
  });
  // 1.18.0 (Johan 19-12): rondleiding «Van bezoek tot Compas» voor het installateursteam — zes delen (uitleg-ecs-werking.js), elk een eigen
  //   video (lengte en opslaglimiet), samen afgespeeld op de niet-openbare pagina UITLEG_ECSW_LINK. Enkel deel 1 met sting en tune.
  const ECSW_LINK = () => process.env.UITLEG_ECSW_LINK || 'https://www.energie-compas.eu/rondleiding-k7q3m9';
  const ecsw = (n) => ({
    naam: 'Van bezoek tot Compas · deel ' + n + ': ' + require('./uitleg-ecs-werking.js').DELEN[n - 1].kort,
    link: ECSW_LINK(), rol: 'docu', beweeg: true, poster: n === 1 ? 1 : 0, sting: n === 1 ? 'Rondleiding' : false, jingle: n === 1,
    stem: () => process.env.UITLEG_STEM_ECSW || process.env.UITLEG_STEM_FLOWS || process.env.UITLEG_STEM || 'cedar',
    tempo: () => +process.env.UITLEG_TEMPO_ECSW || 1.05,
    beelden: async () => {
      const QR = require('qrcode');
      const qr = await QR.toDataURL(ECSW_LINK(), { margin: 1, width: 600, color: { dark: '#101a30', light: '#ffffff' } });
      return require('./uitleg-ecs-werking.js').beelden({ AB: (process.env.EWB_ASSET_BASE || 'https://app.energie-compas.eu').replace(/\/$/, ''), qr, link: ECSW_LINK(), deel: n });
    }
  });
  const UITLEG = {
    ecswerking_1: ecsw(1), ecswerking_2: ecsw(2), ecswerking_3: ecsw(3), ecswerking_4: ecsw(4), ecswerking_5: ecsw(5), ecswerking_6: ecsw(6),
    energiecompas_fr: ecTaal('fr'),
    energiecompas_en: ecTaal('en'),
    energiecompas_de: ecTaal('de'),   // 1.17.0
    // v1.5.0: eigen beelden (uitleg-flows.js) — geen url, wel beelden()
    flows: {
      naam: 'Van bezoek naar ontwerp',   // v1.8.0 (was «Van factuur naar groeipad»)
      rol: 'docu', beweeg: true, poster: 0,
      stem: () => process.env.UITLEG_STEM_FLOWS || process.env.UITLEG_STEM || 'cedar',
      tempo: () => +process.env.UITLEG_TEMPO_FLOWS || 1.05,
      beelden: async () => {
        const QR = require('qrcode');
        const qr = await QR.toDataURL('https://wa.me/32483627958?text=demo', { margin: 1, width: 600, color: { dark: '#101a30', light: '#ffffff' } });
        return require('./uitleg-flows.js').beelden({ AB: (process.env.EWB_ASSET_BASE || 'https://app.energie-compas.eu').replace(/\/$/, ''), qr });
      }
    },
    // v1.6.0: samenwerking installateur × energie-adviseur (uitleg-partners.js)
    partners: {
      naam: 'Eén app, twee sporen',   // v1.8.0 (was «Drie deuren, twee sporen»)
      rol: 'docu', beweeg: true, poster: 0,
      stem: () => process.env.UITLEG_STEM_PARTNERS || process.env.UITLEG_STEM_FLOWS || process.env.UITLEG_STEM || 'cedar',
      tempo: () => +process.env.UITLEG_TEMPO_PARTNERS || +process.env.UITLEG_TEMPO_FLOWS || 1.05,
      beelden: async () => {
        const QR = require('qrcode');
        const qr = await QR.toDataURL('https://wa.me/32483627958?text=demo', { margin: 1, width: 600, color: { dark: '#101a30', light: '#ffffff' } });
        return require('./uitleg-partners.js').beelden({ AB: (process.env.EWB_ASSET_BASE || 'https://app.energie-compas.eu').replace(/\/$/, ''), qr });
      }
    },
    // v1.7.0: Lead Generator — alle functies, met schermafbeeldingen van de live app (uitleg-leadgen.js)
    leadgen: {
      naam: 'De Lead Generator',
      rol: 'docu', beweeg: true, poster: 0,
      stem: () => process.env.UITLEG_STEM_LEADGEN || process.env.UITLEG_STEM_PARTNERS || process.env.UITLEG_STEM || 'cedar',
      tempo: () => +process.env.UITLEG_TEMPO_LEADGEN || 1.05,
      beelden: async () => {
        const QR = require('qrcode');
        const qr = await QR.toDataURL('https://wa.me/32483627958?text=demo', { margin: 1, width: 600, color: { dark: '#101a30', light: '#ffffff' } });
        return require('./uitleg-leadgen.js').beelden({ AB: (process.env.EWB_ASSET_BASE || 'https://app.energie-compas.eu').replace(/\/$/, ''), qr });
      }
    },
    // v1.16.0 (Johan 11-12): zelfde video zonder partnernamen
    leadgenvrij: {
      naam: 'De Lead Generator (zonder partnernamen)',
      rol: 'docu', beweeg: true, poster: 0,
      stem: () => process.env.UITLEG_STEM_LEADGEN || process.env.UITLEG_STEM_PARTNERS || process.env.UITLEG_STEM || 'cedar',
      tempo: () => +process.env.UITLEG_TEMPO_LEADGEN || 1.05,
      beelden: async () => {
        const QR = require('qrcode');
        const qr = await QR.toDataURL('https://wa.me/32483627958?text=demo', { margin: 1, width: 600, color: { dark: '#101a30', light: '#ffffff' } });
        return require('./uitleg-leadgen.js').beelden({ AB: (process.env.EWB_ASSET_BASE || 'https://app.energie-compas.eu').replace(/\/$/, ''), qr, neutraal: true });
      }
    },
    // v1.15.0 (Johan 08-12): handleiding «Van locatie tot afspraak» — Lead Generator 1.24 (uitleg-prospect.js)
    prospect: {
      naam: 'Van locatie tot afspraak',
      sting: 'Handleiding',
      link: process.env.UITLEG_PROSPECT_LINK || 'https://www.energie-compas.eu/apps/gemeenteplan.html',
      rol: 'docu', beweeg: true, poster: 0,
      stem: () => process.env.UITLEG_STEM_PROSPECT || process.env.UITLEG_STEM_LEADGEN || process.env.UITLEG_STEM || 'cedar',
      tempo: () => +process.env.UITLEG_TEMPO_PROSPECT || 1.05,
      beelden: async () => {
        const QR = require('qrcode'), link = process.env.UITLEG_PROSPECT_LINK || 'https://www.energie-compas.eu/apps/gemeenteplan.html';
        const qr = await QR.toDataURL(link, { margin: 1, width: 600, color: { dark: '#101a30', light: '#ffffff' } });
        return require('./uitleg-prospect.js').beelden({ AB: (process.env.EWB_ASSET_BASE || 'https://app.energie-compas.eu').replace(/\/$/, ''), qr, link });
      }
    },
    // v1.9.0: één video in delen — Energie-Compas van lead tot uitvoerbare offerte (uitleg-ec.js)
    energiecompas: {
      naam: 'Energie-Compas',   // v1.10.0: why · what · how · branding · ons geloof
      link: process.env.UITLEG_EC_LINK || 'https://www.energie-compas.eu/bezoek',
      rol: 'docu', beweeg: true, poster: 0,
      stem: () => process.env.UITLEG_STEM_EC || process.env.UITLEG_STEM_FLOWS || process.env.UITLEG_STEM || 'cedar',
      tempo: () => +process.env.UITLEG_TEMPO_EC || 1.05,
      beelden: async () => {
        const QR = require('qrcode');
        const link = process.env.UITLEG_EC_LINK || 'https://www.energie-compas.eu/bezoek';   // v1.11.0: eindpunt = de Energie-Bezoek-link (klik of QR)
        const qr = await QR.toDataURL(link, { margin: 1, width: 600, color: { dark: '#101a30', light: '#ffffff' } });
        return require('./uitleg-ec.js').beelden({ AB: (process.env.EWB_ASSET_BASE || 'https://app.energie-compas.eu').replace(/\/$/, ''), qr, link });
      }
    },
    energiemarkt: {
      naam: 'De energiemarkt-app',
      intro: 'In drie minuten loop je door de energiemarkt-app: de spot- en onbalansprijzen, de productiemix met import en gas, de dagelijkse spread, en hoe je de waarde en de terugverdientijd van zonnepanelen en een batterij berekent.',
      url: process.env.EWB_UITLEG_URL || 'https://app.energie-compas.eu/apps/energiemarkt.html',
      klaar: `(() => { const m = document.getElementById('fd-m1'); const e3 = document.getElementById('fd-e3'); return m && m.textContent.trim() !== '—' && (!e3 || e3.style.display === 'none'); })()`,
      scenes: [
        { titel: 'Overzicht', sel: '#fluctus-dashboard', top: true, tekst: 'Dit is de energiemarkt-app van Energie-Compas. Je ziet hier hoe de Belgische stroommarkt beweegt: spotprijzen, onbalans, wind en zon, de productiemix en gas. We lopen kort alle onderdelen langs.' },
        { titel: 'Energieweerbericht en uitleg', sel: '#fd-ewb-knop', sel2: '#fd-uitleg-knop', tekst: 'Rechtsboven open je het energieweerbericht: de video van elke avond, met de prijzen en het advies voor de dag die komt. Met Uitleg bekijk je deze rondleiding opnieuw.' },
        { titel: 'Periode en lagen', sel: '.fd-controls', tekst: 'Kies hier de periode: zeven dagen, een maand, drie maanden, een jaar of vijf jaar. Vernieuwen haalt de nieuwste gegevens op. Rechts zet je spot, onbalans, wind en zon aan of uit in de grafiek.' },
        { titel: 'Kerncijfers', sel: '#fd-m1', ouder: '.fd-metrics', tekst: 'Deze vier cijfers vatten de gekozen periode samen: de gemiddelde spotprijs, de gemiddelde onbalansprijs, de gemiddelde dagspread tussen het duurste en het goedkoopste uur, en de verhouding tussen onbalans en spread.' },
        { titel: 'Kernboodschap', sel: '#fd-kernboodschap', tekst: 'De kernboodschap zet in één oogopslag op een rij wat de markt in deze periode vertelt.' },
        { titel: 'Spot en onbalans', sel: '#fd-c1', ouder: '.fd-card', tekst: 'De hoofdgrafiek toont de day-ahead spotprijs per uur in het blauw en de onbalansprijs per kwartier in het oranje, samen met de productie uit wind en zon. Zo zie je meteen wanneer stroom goedkoop of duur is, en hoe hard de onbalans uitschiet.' },
        { titel: 'Wat zie ik?', sel: '#fd-explain-btn-c1', tekst: 'Klik op Wat zie ik? voor een analyse van de dag, geschreven op basis van alle gegevens op dit scherm.' },
        { titel: 'Productiemix en spotprijs', sel: '#fd-c3', ouder: '.fd-cbody', tekst: 'De productiemix toont de Belgische productie per bron: kernenergie, gas, wind, zon, water, opslag en biomassa. De witte stippellijn is de netto import, de gele lijn de spotprijs. Zo zie je hoe de prijs zakt wanneer wind en zon veel produceren.' },
        { titel: 'Grenzen en gas', sel: '#fd-grensrij', sel2: '#fd-gasrij', tekst: 'Daaronder volgen de stromen per landsgrens en de gasmarkt: de gasprijs op de Nederlandse beurs, en hoe vol de gasopslag is in Europa en in België, vergeleken met vorig jaar.' },
        { titel: 'Tab dagelijkse spread', klik: `fdShowTab('dagspread')`, sel: '#fd-tab-dagspread', tekst: 'In het tabblad dagelijkse spread zie je per dag het verschil tussen het duurste en het goedkoopste uur, de grootste onbalansprijs en de verhouding tussen beide. Met de filters selecteer je bijvoorbeeld enkel de dagen met een kleine spread.' },
        { titel: 'Tab waardeberekening', klik: `fdShowTab('waarde')`, sel: '#fd-tab-waarde', tekst: 'Het tabblad waardeberekening raamt wat zonnepanelen en een batterij opbrengen met de marktprijzen van de gekozen periode. Vul het vermogen en de prijs in, en je ziet de bruto waarde en de terugverdientijd: voor zonnestroom met en zonder afschakelen bij negatieve prijzen, en voor een batterij die eigen zonnestroom opslaat, op de spotmarkt handelt of meebeweegt met de onbalans.' },
        { titel: 'Evolutie terugverdientijd', klik: `fdShowEvolution()`, klaar: `(() => { const a = document.getElementById('fd-sa-evo-wrap'), b = document.getElementById('fd-bc-evo-wrap'); const c1 = document.getElementById('fd-sa-evo-canvas'), c2 = document.getElementById('fd-bc-evo-canvas'); return a && b && a.style.display === 'block' && b.style.display === 'block' && window.Chart && Chart.getChart(c1) && Chart.getChart(c2); })()`, sel: '#fd-sa-evo-wrap', sel2: '#fd-bc-evo-wrap', tekst: 'Met de knop onderaan toon je hoe de terugverdientijd van zonnepanelen en van een batterij evolueerde over de voorbije vier jaar, telkens berekend over de twaalf maanden ervoor. Zo zie je of de markt een investering aantrekkelijker maakt of net niet.' }
      ],
      slot: 'Alle cijfers komen rechtstreeks van Elia, ENTSO-E en de gasmarkt, en worden automatisch bijgewerkt. Wil je weten wat dit voor jouw bedrijf betekent? Vraag een analyse op maat.'
    }
  };
  const UW = 1120, UH = 630, UDSF = 1920 / 1120; // schermafbeeldingen 1920×1080 (iets ingezoomd: tekst leesbaarder)
  function uitlegKaart(titel, sub, eind) {
    return `<!doctype html><html><head><meta charset="utf-8"><link href="https://fonts.googleapis.com/css2?family=Poppins:wght@400;600;800&display=swap" rel="stylesheet">
<style>*{margin:0;padding:0;box-sizing:border-box}body{width:${UW}px;height:${UH}px;overflow:hidden;font-family:Poppins,Arial,sans-serif;background:radial-gradient(ellipse at 50% 40%,#22345c 0%,#14203a 65%);color:#fff;display:flex;flex-direction:column;align-items:center;justify-content:center;text-align:center;position:relative}
img{height:84px;margin-bottom:34px}.e{color:#05B050;font-weight:600;letter-spacing:6px;text-transform:uppercase;font-size:20px}.t{font-size:52px;font-weight:800;margin-top:10px}.s{font-size:22px;color:#b9c4d6;margin-top:16px;max-width:900px;line-height:1.4}
.m{margin-top:26px;font-size:30px;font-weight:800;color:#4be08a}.band{position:absolute;left:0;right:0;bottom:0;height:8px;background:#05B050}</style></head><body>
<img src="https://app.energie-compas.eu/apps/ec-logo-dark.png"><div class="e">${eind ? 'Analyse op maat' : 'Uitleg'}</div><div class="t">${esc(titel)}</div><div class="s">${esc(sub)}</div>${eind ? `<div class="m">${esc(CTA_MAIL)}</div>` : ''}<div class="band"></div></body></html>`;
  }
  const MARKEER = `window.__ewbMarkeer = function (sels, titel, top) {
    document.querySelectorAll('.__ewbm').forEach(e => e.remove());
    const els = sels.map(s => s && document.querySelector(s)).filter(Boolean);
    if (!els.length) return false;
    if (top) window.scrollTo(0, 0); else els[0].scrollIntoView({ block: 'center' });
    const r = els.map(e => e.getBoundingClientRect()).reduce((a, b) => ({ left: Math.min(a.left, b.left), top: Math.min(a.top, b.top), right: Math.max(a.right, b.right), bottom: Math.max(a.bottom, b.bottom) }));
    const p = 8, vh = innerHeight, vw = innerWidth;
    const L = Math.max(4, r.left - p), T = Math.max(4, r.top - p), R = Math.min(vw - 4, r.right + p), B = Math.min(vh - 4, r.bottom + p);
    const o = document.createElement('div'); o.className = '__ewbm';
    o.style.cssText = 'position:fixed;left:' + L + 'px;top:' + T + 'px;width:' + (R - L) + 'px;height:' + (B - T) + 'px;border:3px solid #05B050;border-radius:10px;box-shadow:0 0 0 9999px rgba(1,4,9,' + (top ? '0' : '.58') + '),0 0 24px rgba(5,176,80,.6);z-index:99998;pointer-events:none';
    if (top) o.style.border = 'none';
    const c = document.createElement('div'); c.className = '__ewbm';
    c.textContent = titel;
    const cy = T > 60 ? T - 46 : Math.min(vh - 50, B + 10);
    c.style.cssText = 'position:fixed;left:' + Math.min(Math.max(12, L), vw - 420) + 'px;top:' + cy + 'px;background:#05B050;color:#fff;font:700 18px Poppins,Arial,sans-serif;padding:7px 14px;border-radius:8px;z-index:99999;letter-spacing:.5px;box-shadow:0 6px 18px rgba(0,0,0,.4)';
    document.body.appendChild(o); document.body.appendChild(c); return true;
  };`;
  let uitlegBezig = null;
  async function maakUitleg(appId) {
    const U = UITLEG[appId]; if (!U) throw new Error('onbekende app ' + appId);
    if (uitlegBezig) throw new Error('al bezig: ' + uitlegBezig);
    uitlegBezig = appId; const t0 = Date.now();
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'uitleg-'));
    const ROLU = U.rol || 'gids';
    _stemmen = { gids: process.env.UITLEG_STEM || 'cedar' }; if (U.stem) _stemmen[ROLU] = U.stem();
    _asrTaal = U.lang || 'nl';   // v1.14.0
    const segs = []; let metStem = true;
    try {
      const puppeteer = require('puppeteer-core');
      const browser = await puppeteer.launch({ executablePath: process.env.PUPPETEER_EXECUTABLE_PATH || '/usr/bin/chromium', args: ['--no-sandbox', '--disable-dev-shm-usage', '--font-render-hinting=none'] });
      const beelden = [];
      try {
        const page = await browser.newPage(); await page.setViewport({ width: UW, height: UH, deviceScaleFactor: UDSF });
        // v1.2.2: bewegend kompas uit het logo + begintune, dan titelkaart met gesproken aankondiging
        if (U.sting !== false) try { const sv = await renderSting(page, {}, dir, { a: U.sting || 'Uitleg', b: U.naam, bw: UW, bh: UH }); beelden.push({ video: sv, dur: STING_S }); } catch (e) { log('uitleg sting:', e.message); }   // 1.18.0: sting:false (vervolgdelen)
        if (U.beelden) { // v1.5.0: eigen HTML-beelden
          const L = await U.beelden(); if (U.beweeg) await page.setViewport({ width: UW, height: UH, deviceScaleFactor: 2880 / UW }); // zoom → beeld in 2880×1620 (na de sting: die blijft 1920×1080)
          for (let i = 0; i < L.length; i++) {
            await page.setContent(L[i].html, { waitUntil: 'load', timeout: 20000 }).catch(e => log('uitleg beeld:', e.message));
            await page.evaluate(() => Promise.race([Promise.all([document.fonts ? document.fonts.ready : 0, ...[...document.images].map(im => im.complete ? 0 : new Promise(r => { im.onload = im.onerror = r; }))]), new Promise(r => setTimeout(r, 8000))])).catch(() => {});
            await new Promise(r => setTimeout(r, 300));
            const img = path.join(dir, `f${String(i).padStart(2, '0')}.jpg`);
            await page.screenshot({ path: img, type: 'jpeg', quality: 92 }); beelden.push({ img, tekst: L[i].tekst, titel: L[i].titel, eind: !!L[i].eind, beweeg: !!U.beweeg && !L[i].eind, i });
          }
        } else {
        await page.setContent(uitlegKaart(U.naam, 'Een rondleiding langs alle onderdelen'), { waitUntil: 'load', timeout: 15000 }).catch(() => {});
        await page.screenshot({ path: path.join(dir, 'k0.jpg'), type: 'jpeg', quality: 90 }); beelden.push({ img: path.join(dir, 'k0.jpg'), tekst: U.intro || null, min: 2.6 });
        await page.goto(U.url, { waitUntil: 'networkidle2', timeout: 90000 }).catch(e => log('uitleg goto:', e.message));
        for (let i = 0; i < 90; i++) { if (await page.evaluate(U.klaar).catch(() => false)) break; await new Promise(r => setTimeout(r, 1000)); }
        await new Promise(r => setTimeout(r, 2500));
        await page.evaluate(MARKEER);
        for (let i = 0; i < U.scenes.length; i++) {
          const sc = U.scenes[i];
          if (sc.klik) { await page.evaluate(sc.klik).catch(e => log('uitleg klik:', e.message)); await new Promise(r => setTimeout(r, 2500)); }
          if (sc.klaar) { for (let k = 0; k < 40; k++) { if (await page.evaluate(sc.klaar).catch(() => false)) break; await new Promise(r => setTimeout(r, 1000)); } await new Promise(r => setTimeout(r, 1200)); } // v1.2.1: wachten tot de grafiek getekend is
          const sels = await page.evaluate((s) => {
            const pick = sel => { const e = document.querySelector(sel.sel); if (!e) return null; if (sel.ouder) { const o = e.closest(sel.ouder); if (o) { o.setAttribute('data-ewbm', sel.i); return `[data-ewbm="${sel.i}"]`; } } return sel.sel; };
            return [pick(s), s.sel2 ? pick({ sel: s.sel2, i: s.i + 'b' }) : null].filter(Boolean);
          }, { sel: sc.sel, sel2: sc.sel2, ouder: sc.ouder, i: 's' + i });
          const ok = await page.evaluate((a, t, top) => window.__ewbMarkeer(a, t, top), sels, sc.titel, !!sc.top);
          if (!ok) log('uitleg: onderdeel niet gevonden', sc.sel);
          await new Promise(r => setTimeout(r, 600));
          const img = path.join(dir, `s${String(i).padStart(2, '0')}.jpg`);
          await page.screenshot({ path: img, type: 'jpeg', quality: 90 }); beelden.push({ img, tekst: sc.tekst, titel: sc.titel });
        }
        await page.setContent(uitlegKaart('Wat betekent dit voor jouw bedrijf?', 'Vraag een analyse op maat: mail je energiefactuur naar', true), { waitUntil: 'load', timeout: 15000 }).catch(() => {});
        await page.screenshot({ path: path.join(dir, 'k1.jpg'), type: 'jpeg', quality: 90 }); beelden.push({ img: path.join(dir, 'k1.jpg'), tekst: U.slot, eind: true });
        }
      } finally { await browser.close().catch(() => {}); }
      // stem + segmenten
      const tempo = Math.min(1.3, Math.max(1, (U.tempo ? U.tempo() : 0) || +process.env.UITLEG_TEMPO || 1.12));
      const al = [], uitlegAsr = [];
      for (let i = 0; i < beelden.length; i++) {
        const b = beelden[i]; let dur = b.min || 2.5, wav = null;
        if (b.video) { // kant-en-klare clip (sting): stil stemspoor, de begintune ligt eronder
          segs.push({ out: b.video, dur: b.dur }); const w = path.join(dir, `w${i}.wav`);
          await run('ffmpeg', ['-y', '-f', 'lavfi', '-i', 'anullsrc=r=44100:cl=stereo', '-t', b.dur.toFixed(3), w]); al.push(`file '${w}'`); continue;
        }
        if (b.tekst && metStem) {
          const ap = path.join(dir, `a${i}.mp3`);
          try {
            if (await tts(b.tekst, ap, ROLU)) {
              const ap2 = ap.replace('.mp3', '.t.mp3'); await run('ffmpeg', ['-y', '-i', ap, '-filter:a', `atempo=${tempo}`, ap2]);
              dur = (await duur(ap2)) + 0.6 + (b.eind ? 3.5 : 0); wav = ap2; uitlegAsr.push({ blok: b.titel || (b.eind ? 'Slot' : 'Aankondiging'), verwacht: b.tekst, pad: ap2 });
            } else metStem = false;
          } catch (e) { log('uitleg tts:', e.message); metStem = false; }
        }
        if (!wav) dur = Math.max(dur, b.tekst ? Math.max(4, b.tekst.split(/\s+/).length / 2.6) : dur);
        const out = path.join(dir, `v${i}.mp4`), tmp = path.join(dir, `v${i}.tmp.mp4`);
        if (b.beweeg) { // v1.5.0: langzame zoom (afwisselend in/uit), zachte overgang
          const N = Math.ceil(dur * FPS) + 2, Z = 0.035, z = b.i % 2 ? `${1 + Z}-${Z}*on/${N}` : `1+${Z}*on/${N}`;
          await run('ffmpeg', ['-y', '-i', b.img, '-vf', `zoompan=z='${z}':x='iw/2-(iw/zoom/2)':y='ih/2-(ih/zoom/2)':d=${N}:s=1920x1080:fps=${FPS},format=yuv420p,trim=duration=${dur.toFixed(3)},fade=t=in:st=0:d=0.4,setpts=PTS-STARTPTS`, '-r', String(FPS), '-c:v', 'libx264', '-crf', '20', '-preset', 'veryfast', '-pix_fmt', 'yuv420p', tmp]);
        } else
        await run('ffmpeg', ['-y', '-framerate', String(FPS), '-i', b.img, '-vf', `scale=1920:1080,format=yuv420p,loop=-1:1,trim=duration=${dur.toFixed(3)},fade=t=in:st=0:d=0.3,setpts=PTS-STARTPTS`, '-r', String(FPS), '-c:v', 'libx264', '-crf', '22', '-preset', 'veryfast', '-pix_fmt', 'yuv420p', tmp]);
        fs.renameSync(tmp, out); segs.push({ out, dur });
        const w = path.join(dir, `w${i}.wav`);
        if (wav) await run('ffmpeg', ['-y', '-i', wav, '-af', `apad,atrim=0:${dur.toFixed(3)}`, '-ar', '44100', '-ac', '2', w]);
        else await run('ffmpeg', ['-y', '-f', 'lavfi', '-i', 'anullsrc=r=44100:cl=stereo', '-t', dur.toFixed(3), w]);
        al.push(`file '${w}'`);
      }
      const lf = path.join(dir, 'l.txt'); fs.writeFileSync(lf, segs.map(s => `file '${s.out}'`).join('\n'));
      const stil = path.join(dir, 'stil.mp4'); await run('ffmpeg', ['-y', '-f', 'concat', '-safe', '0', '-i', lf, '-c', 'copy', stil]);
      const af = path.join(dir, 'a.txt'); fs.writeFileSync(af, al.join('\n'));
      const ruw = path.join(dir, 'ruw.wav'); await run('ffmpeg', ['-y', '-f', 'concat', '-safe', '0', '-i', af, '-c', 'copy', ruw]);
      const stem = path.join(dir, 'stem.wav'); await run('ffmpeg', ['-y', '-i', ruw, '-af', 'loudnorm=I=-16:TP=-1.5:LRA=11', '-ar', '44100', '-ac', '2', stem]);
      const T = segs.reduce((a, s) => a + s.dur, 0), eind = path.join(dir, 'uitleg.mp4');
      const JV = Math.min(1, Math.max(0.05, +process.env.EWB_JINGLE_VOLUME || 0.45));
      if (U.jingle !== false && fs.existsSync(JINGLE_BEGIN) && fs.existsSync(JINGLE_EINDE)) {   // 1.18.0: jingle:false (vervolgdelen)
        const eStart = Math.max(0, T - 5.5), s0 = segs[0].dur - 0.3;
        const fc = `[1:a]apad,atrim=0:${T.toFixed(3)}[v];[2:a]aformat=sample_rates=44100:channel_layouts=stereo,volume=eval=frame:volume='${JV}*if(lt(t,${s0.toFixed(2)}),1,max(0.12,1-(t-${s0.toFixed(2)})/0.6*0.88))'[b];[3:a]aformat=sample_rates=44100:channel_layouts=stereo,adelay=${Math.round(eStart * 1000)}|${Math.round(eStart * 1000)},volume=eval=frame:volume='${JV}*0.6'[e];[v][b][e]amix=inputs=3:duration=first:normalize=0,alimiter=limit=0.95[a]`;
        await run('ffmpeg', ['-y', '-i', stil, '-i', stem, '-i', JINGLE_BEGIN, '-i', JINGLE_EINDE, '-filter_complex', fc, '-map', '0:v', '-map', '[a]', '-c:v', 'copy', '-c:a', 'aac', '-b:a', '160k', '-t', T.toFixed(3), '-movflags', '+faststart', eind]);
      } else await run('ffmpeg', ['-y', '-i', stil, '-i', stem, '-map', '0:v', '-map', '1:a', '-c:v', 'copy', '-c:a', 'aac', '-b:a', '160k', '-shortest', '-movflags', '+faststart', eind]);
      if (process.env.EWB_UITLEG_LOKAAL) { fs.copyFileSync(eind, path.join(process.env.EWB_UITLEG_LOKAAL, appId + '.mp4')); beelden.filter(b => b.img).forEach((b, i) => fs.copyFileSync(b.img, path.join(process.env.EWB_UITLEG_LOKAAL, `beeld${i}.jpg`))); return { lokaal: true, duur: T }; } // enkel lokale test
      { // v1.14.1: opslaglimiet (Supabase ±50 MB) — te groot (bv. de langere Franse versie) → opnieuw coderen op een doelbitrate
        const MAXB = (+process.env.UITLEG_MAX_MB || 45) * 1024 * 1024, groot = fs.statSync(eind).size;
        if (groot > MAXB) {
          const kbps = Math.max(300, Math.floor(MAXB * 8 / 1000 / T * 0.92) - 170), kl = path.join(dir, 'uitleg.klein.mp4');
          await run('ffmpeg', ['-y', '-i', eind, '-c:v', 'libx264', '-preset', 'veryfast', '-b:v', kbps + 'k', '-maxrate', kbps + 'k', '-bufsize', (2 * kbps) + 'k', '-pix_fmt', 'yuv420p', '-c:a', 'copy', '-movflags', '+faststart', kl]);
          fs.renameSync(kl, eind); log(`uitleg ${appId}: ${Math.round(groot / 1048576)} MB → ${Math.round(fs.statSync(eind).size / 1048576)} MB (${kbps} kbps)`);
        }
      }
      const vp = `uitleg/${appId}.mp4`, pp = `uitleg/${appId}.jpg`;
      await sbPut('ewb', vp, fs.readFileSync(eind), 'video/mp4');
      { const pb = beelden.filter(b => b.img); await sbPut('ewb', pp, fs.readFileSync((U.poster != null ? pb[U.poster] : pb[1] || pb[0]).img), 'image/jpeg'); }
      const asr = metStem ? await asrControle(uitlegAsr) : null;
      const st = await state(); st.uitleg = st.uitleg || {};
      st.uitleg[appId] = { video: publiekeUrl(vp) + '?v=' + Date.now(), poster: publiekeUrl(pp) + '?v=' + Date.now(), link: U.link || null, duur: T, metStem, gemaakt: new Date().toISOString(), versie: EWB_VERSIE, stem: _stemmen.gids, asr };
      await bewaarState();
      try { // v1.3.0: mail «uitlegvideo klaar» met link en stemcontrole
        const to = (opt.reviewTo || process.env.EWB_REVIEW_TO || process.env.AUDIT_MAIL_TO || '').split(',').map(x => x.trim()).filter(Boolean);
        if (to.length && process.env.BREVO_API_KEY) await brevo('/smtp/email', 'POST', { sender: afzender(), to: to.map(email => ({ email })), subject: `Uitlegvideo klaar: ${U.naam}${asr && asr.afwijkend ? ' — ' + asr.afwijkend + ' blok(ken) herbeluisteren' : ''}`,
          htmlContent: `<div style="font-family:Arial,sans-serif;max-width:600px;color:#1b2a3d"><p style="font-size:13px;color:#05B050;letter-spacing:1px;text-transform:uppercase">Uitlegvideo · ${esc(U.naam)}</p><p><a href="${esc(st.uitleg[appId].video)}"><img src="${esc(st.uitleg[appId].poster)}" style="width:100%;border-radius:8px"></a></p><p><a href="${esc(st.uitleg[appId].video)}">▶ Video openen</a> (${Math.round(T)} s)</p>${asrHtml(asr)}</div>` });
      } catch (e) { log('uitleg mail:', e.message); }
      log(`uitleg ${appId} klaar in ${Math.round((Date.now() - t0) / 1000)} s, ${Math.round(T)} s video`);
      return st.uitleg[appId];
    } finally { uitlegBezig = null; fs.rmSync(dir, { recursive: true, force: true }); }
  }
  app.get('/api/uitleg/:app', async (req, res) => {
    try { const st = await state(); const u = st.uitleg && st.uitleg[req.params.app]; res.set('cache-control', 'public, max-age=60'); res.json(u ? { ok: true, ...u, bezig: uitlegBezig === req.params.app } : { ok: false, bezig: uitlegBezig === req.params.app }); }
    catch (e) { res.status(500).json({ error: e.message }); }
  });
  app.post('/api/uitleg/:app/maak', async (req, res) => {
    if (!(await isManager(req))) return res.status(403).json({ error: 'enkel managers' });
    if (!UITLEG[req.params.app]) return res.status(404).json({ error: 'onbekende app' });
    if (uitlegBezig) return res.status(409).json({ error: 'al bezig: ' + uitlegBezig });
    maakUitleg(req.params.app).catch(e => { log('uitleg fout:', e.message); _uitlegFout = e.message; });
    _uitlegFout = null; res.json({ ok: true, gestart: true });
  });
  let _uitlegFout = null;
  app.get('/api/uitleg/:app/status', async (req, res) => { const st = await state(); res.json({ bezig: uitlegBezig, fout: _uitlegFout, laatste: st.uitleg && st.uitleg[req.params.app] || null }); });

  return { genereer, publiceer, _intern: { maakUitleg, UITLEG, analyse, maakScript, sceneHtml, render, haalData, brussel, renderSting, STING_S, JINGLE_BEGIN, JINGLE_EINDE } };   // + renderSting/jingles voor vena-video.js (V&A-video)
};
