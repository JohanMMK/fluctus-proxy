'use strict';
// Uitlegvideo «Energie-Compas: van lead tot uitvoerbare offerte» (UITLEG.energiecompas; ewb.js v1.9.0, Johan 01-12-2026) — één video in
// delen die de drie vorige (flows, partners, leadgen) samenvat in het perspectief van het Energie-Bezoek met DRIE sporen:
//   0 · Energie-Compas: B2C en B2B, elektrificatie, lagere en stabielere €/MWh en €/km; eerste stap klein, rendabel, juiste richting.
//   1 · Lead Generator (schermen uitleg-leadgen) + communities die hun eigen ledendata koppelen.
//   2 · Het bezoek: drie adviseurs (laden/e-mobiliteit, energielevering, energieadvies/financiering) × drie invalshoeken
//       (eigen productie, e-mobility, flex/batterij) in Energie-Bezoek (schermen uitleg-eb, demo Kortrijk, MS-cabine).
//   3 · Energie-Compas: de afrekening volstaat → profiel, ontwerp, uitvoerbare offerte; uitvoering door een EPC onder toezicht
//       (ECS Power, EME, Voltmaster, Elindus).
//   Conclusie: minimale frictie, relevante touchpoints, convenient, simple makes volume; partners: no cure no pay, white label.
// Adressen en telefoonnummers staan enkel in beeld en worden niet uitgesproken.

const BW = 1120, BH = 630;
const GROEN = '#05B050', BL_GROEN = '#6BAE41', NAVY = '#101a30', NAVY2 = '#1a2846';
const esc = s => String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');

function basis(inhoud, o = {}) {
  const AB = o.AB;
  const bg = o.bg ? `url('${AB}/ec-img/campagne/${o.bg}.jpg') ${o.pos || 'center'}/${o.maat || 'cover'} no-repeat` : `radial-gradient(ellipse at 50% 40%,#22345c 0%,#14203a 65%)`;
  const rechts = !!o.rechts;
  const sluier = o.bg ? (rechts
    ? `linear-gradient(270deg,${NAVY} 0%,${NAVY} 50%,rgba(16,26,48,.86) 60%,rgba(16,26,48,.25) 80%,rgba(16,26,48,.15) 100%)`
    : `linear-gradient(90deg,${NAVY} 0%,${NAVY} 50%,rgba(16,26,48,.86) 60%,rgba(16,26,48,.25) 80%,rgba(16,26,48,.15) 100%)`) : 'none';
  return `<!doctype html><html><head><meta charset="utf-8"><link href="https://fonts.googleapis.com/css2?family=Poppins:wght@400;500;600;700;800&display=swap" rel="stylesheet">
<style>*{margin:0;padding:0;box-sizing:border-box}
body{width:${BW}px;height:${BH}px;overflow:hidden;font-family:Poppins,Arial,sans-serif;color:#fff;background:${bg};position:relative}
.sl{position:absolute;inset:0;background:${sluier}}
.pn{position:absolute;top:0;bottom:0;${rechts ? 'right:0' : 'left:0'};width:${o.breed || 600}px;padding:40px 46px 34px 54px;display:flex;flex-direction:column;justify-content:center}
.lg{height:26px;display:block}.lgr{display:flex;gap:18px;align-items:center;margin-bottom:22px}
.ey{display:flex;align-items:center;gap:10px;color:${GROEN};font-weight:600;letter-spacing:2.5px;text-transform:uppercase;font-size:13px;margin-bottom:12px}
.ey:before{content:'';width:3px;height:16px;background:${GROEN};display:block}
.ey.bl{color:${BL_GROEN}}.ey.bl:before{background:${BL_GROEN}}
h1{font-size:38px;line-height:1.14;font-weight:700;letter-spacing:-.3px}
h1 em{font-style:normal;color:${GROEN}}
.sub{font-size:16px;color:#b9c4d6;line-height:1.5;margin-top:12px}
.band{position:absolute;left:0;right:0;bottom:0;height:6px;background:${GROEN}}
.merk{position:absolute;${rechts ? 'right:46px' : 'left:54px'};bottom:22px;font-size:11px;font-weight:700;letter-spacing:1.5px;color:#9fb0c8}
.kaart{background:rgba(255,255,255,.06);border:1px solid rgba(255,255,255,.13);border-radius:14px;padding:16px 18px}
.chip{display:inline-flex;align-items:center;gap:8px;padding:7px 14px;border-radius:999px;background:rgba(5,176,80,.14);border:1px solid rgba(5,176,80,.55);color:#dff7e8;font-size:14px;font-weight:600}
.n{font-variant-numeric:tabular-nums}
${o.css || ''}</style></head><body><div class="sl"></div>${o.los || ''}<div class="pn">${inhoud}</div>${o.merk === false ? '' : `<div class="merk">${o.merkTekst || 'ENERGIE-COMPAS'}</div>`}<div class="band"></div></body></html>`;
}
const ecLogo = (AB, h = 26) => `<img class="lg" style="height:${h}px" src="${AB}/apps/ec-logo-dark.png">`;
const blLogo = (AB, h = 30) => `<img class="lg" style="height:${h}px" src="${AB}/apps/bl/betere-lader-logo-wit.svg">`;

// eenvoudige lijn-iconen (geen emoji: Chromium op de server heeft geen emoji-lettertype)
const IC = {
  stekker: '<path d="M9 2v6M15 2v6M6 8h12v4a6 6 0 0 1-12 0zM12 18v4" />',
  batterij: '<rect x="3" y="7" width="16" height="10" rx="2"/><path d="M21 11v2M7 10v4M11 10v4"/>',
  zon: '<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/>',
  sturing: '<path d="M4 6h10M18 6h2M4 12h4M12 12h8M4 18h12M20 18h0"/><circle cx="16" cy="6" r="2"/><circle cx="10" cy="12" r="2"/><circle cx="18" cy="18" r="2"/>',
  mail: '<rect x="3" y="5" width="18" height="14" rx="2"/><path d="M3 7l9 6 9-6"/>',
  check: '<path d="M5 12l5 5 9-10"/>',
  pijl: '<path d="M5 12h14M13 6l6 6-6 6"/>',
  foto: '<rect x="3" y="5" width="18" height="14" rx="2"/><circle cx="9" cy="10" r="2"/><path d="M21 16l-5-5-8 8"/>',
  wagen: '<path d="M3 13l2-5h14l2 5v4H3z"/><circle cx="7.5" cy="17" r="1.6"/><circle cx="16.5" cy="17" r="1.6"/>'
};
const ic = (k, s = 22, kl = '#fff', w = 1.8) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="${kl}" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round">${IC[k]}</svg>`;

const EB = require('./uitleg-eb.js');
const { D, gsm, gsmMail, team, poweredBy, groeipad } = EB;

// browserkader met een schermafbeelding van de Lead Generator (uitleg-leadgen); mk = [x,y,b,h] in fracties
function scherm(AB, naam, w, h, url, mk, o = {}) {
  const maxW = o.maxW || 600, maxH = o.maxH || 520, s = Math.min(maxW / w, (maxH - 30) / h), W = Math.round(w * s), H = Math.round(h * s);
  const m = mk ? `<div style="position:absolute;left:${Math.round(mk[0] * W) - 4}px;top:${30 + Math.round(mk[1] * H) - 4}px;width:${Math.round(mk[2] * W) + 8}px;height:${Math.round(mk[3] * H) + 8}px;border:3px solid ${GROEN};border-radius:9px;box-shadow:0 0 0 9999px rgba(1,4,9,.32),0 0 20px rgba(5,176,80,.7)"></div>` : '';
  return `<div style="position:absolute;right:${o.right != null ? o.right : 40}px;top:50%;transform:translateY(-50%);width:${W}px;background:#fff;border-radius:12px;overflow:hidden;box-shadow:0 22px 60px rgba(0,0,0,.55),0 0 0 1px rgba(255,255,255,.18)">
    <div style="height:30px;background:#e8ecf2;display:flex;align-items:center;gap:7px;padding:0 12px"><i style="width:10px;height:10px;border-radius:50%;display:block;background:#ff5f57"></i><i style="width:10px;height:10px;border-radius:50%;display:block;background:#febc2e"></i><i style="width:10px;height:10px;border-radius:50%;display:block;background:#28c840"></i><div style="flex:1;margin-left:10px;height:19px;border-radius:6px;background:#fff;color:#5b6b85;font-size:11px;line-height:19px;padding:0 10px;font-family:Arial,sans-serif;white-space:nowrap;overflow:hidden">${esc(url)}</div></div>
    <img src="${AB}/ec-img/uitleg-leadgen/${naam}.jpg" style="display:block;width:${W}px;height:${H}px">${m}</div>`;
}

function beelden({ AB, qr }) {
  const L = [];
  const regel = (t, k = 'check') => `<div style="display:flex;gap:10px;align-items:center;font-size:15px;line-height:1.35">${EB.ic(k, 18, GROEN, 2.4)}<span>${t}</span></div>`;
  const regels = (...r) => `<div style="display:flex;flex-direction:column;gap:10px;margin-top:18px">${r.map(x => Array.isArray(x) ? regel(x[0], x[1]) : regel(x)).join('')}</div>`;
  const stap = (n, t) => `<div style="display:flex;gap:11px;align-items:flex-start"><span style="flex:none;width:26px;height:26px;border-radius:50%;background:${GROEN};display:flex;align-items:center;justify-content:center;font-weight:700;font-size:13px">${n}</span><span style="font-size:15px;line-height:1.35;padding-top:2px">${t}</span></div>`;
  const stappen = (...r) => `<div style="display:flex;flex-direction:column;gap:11px;margin-top:18px">${r.map((t, i) => stap(i + 1, t)).join('')}</div>`;
  const deel = (n, t) => `<div class="ey">Deel ${n} · ${t}</div>`;
  const DL = ['ENERGIE-COMPAS · DEEL 0 · WAAROM', 'ENERGIE-COMPAS · DEEL 1 · LEAD GENERATOR', 'ENERGIE-COMPAS · DEEL 2 · HET BEZOEK', 'ENERGIE-COMPAS · DEEL 3 · DE OFFERTE'];
  const metGsm = (titel, tekst, inhoud, naam, mk, d) => L.push({ titel, tekst, html: basis(inhoud, { AB, breed: 600, los: gsm(AB, naam, mk, { right: 130 }), merkTekst: DL[d] }) });
  const U_KAART = 'app.energie-compas.eu/apps/gemeentekaart · Roeselare';

  // ── Aankondiging
  L.push({ titel: 'Aankondiging', tekst: 'Energie-Compas in vier delen: waarom we elektrificeren, hoe je de juiste bedrijven vindt, hoe drie adviseurs met één bezoek drie kansen tonen, en hoe één factuur volstaat voor een uitvoerbare offerte.',
    html: basis(`<div style="margin-top:auto;margin-bottom:auto">
      <div class="lgr">${ecLogo(AB, 30)}</div>
      <div class="ey">Uitleg · voor adviseurs en partners</div>
      <h1 style="font-size:40px">Van lead tot<br><em>uitvoerbare offerte</em></h1>
      <div style="display:flex;flex-direction:column;gap:8px;margin-top:22px">${['0 · Energie-Compas', '1 · Lead Generator', '2 · Het bezoek: drie adviseurs, drie invalshoeken', '3 · Eén factuur: profiel, ontwerp, offerte'].map(t => `<span class="chip" style="align-self:flex-start">${t}</span>`).join('')}</div></div>`, { AB, bg: 'b00-basis', pos: 'center' }) });

  // ── DEEL 0 · Energie-Compas
  const kol = (k, kop, t) => `<div class="kaart" style="flex:1;padding:16px"><div style="display:flex;gap:10px;align-items:center">${EB.ic(k, 24, GROEN, 2)}<span style="font-size:17px;font-weight:700">${kop}</span></div><div style="font-size:13.5px;color:#cdd6e3;margin-top:8px;line-height:1.45">${t}</div></div>`;
  L.push({ titel: 'Elektrificatie', tekst: 'Gezinnen en bedrijven elektrificeren: hun wagens, hun verwarming, hun processen. Wie dat slim doet, krijgt een lagere en stabielere prijs per megawattuur, en per kilometer.',
    html: basis(`${deel(0, 'Energie-Compas')}<h1 style="font-size:32px">Elektrificeren met een<br><em>lagere en stabielere</em> prijs</h1>
      <div style="display:flex;gap:12px;margin-top:22px">${kol('bouw', 'B2C', 'Gezinnen: wagen, warmtepomp, zon en een thuisbatterij.')}${kol('bord', 'B2B', 'Bedrijven: vloot, processen, zon, batterij en de aansluiting.')}</div>
      <div style="display:flex;gap:12px;margin-top:14px">${kol('euro', '€ per MWh', 'Lager en stabieler: minder afhankelijk van piekprijzen.')}${kol('wagen', '€ per km', 'Laden op goedkope uren en eigen zon.')}</div>`, { AB, bg: 'kmo-transitie-1', pos: 'right center', breed: 660, merkTekst: DL[0] }) });
  L.push({ titel: 'Eerste stap', tekst: 'De eerste stap in de elektrificatie is beter klein: rendabel, maar in de juiste richting. Daarna komt er elk jaar een stap bij, met meer wagens, meer zon of een batterij. Daarvoor is er Energie-Compas.',
    html: basis(`${deel(0, 'Energie-Compas')}<h1 style="font-size:32px">De eerste stap: <em>klein</em>,<br>rendabel, juiste richting</h1>${groeipad()}
      <div class="sub" style="margin-top:22px">Jaar na jaar een stap: meer wagens · meer zon · een batterij</div>`, { AB, bg: 'w11-di', pos: 'left center', rechts: true, merkTekst: DL[0] }) });

  // ── DEEL 1 · Lead Generator
  L.push({ titel: 'Lead Generator: de kaart', tekst: 'Het begint bij de Lead Generator. Per gemeente zie je de bedrijfsparkings, de middenspanningscabines met hun restcapaciteit, en de bestaande laadpalen.',
    html: basis(`${deel(1, 'Lead Generator')}<h1 style="font-size:30px">Parkings, cabines<br>en <em>laadpalen</em></h1>${regels('Bedrijfsparkings per gemeente', 'MS-cabines met restcapaciteit', 'Bestaande laadpalen')}`,
      { AB, breed: 440, los: scherm(AB, '02-kaart', 1470, 800, U_KAART, [0, 0.07, 0.225, 0.93]), merkTekst: DL[1] }) });
  L.push({ titel: 'Lead Generator: verrijken en bellen', tekst: 'Met één klik verrijk je een plek met het bedrijf, het telefoonnummer en het zonnepotentieel van het dak. Alles komt in de bellijst, met de opvolging per lead.',
    html: basis(`${deel(1, 'Lead Generator')}<h1 style="font-size:30px">Verrijken,<br><em>bellen</em>, opvolgen</h1>${regels(['Bedrijf, telefoon, website', 'tel'], ['kWp op het dak', 'zon'], 'Bellijst en opvolging per lead')}`,
      { AB, breed: 440, los: scherm(AB, '05-verrijkt', 1000, 648, U_KAART, [0.01, 0.48, 0.32, 0.43]), merkTekst: DL[1] }) });
  const knoop = (t, x, y, kl) => `<div style="position:absolute;left:${x}px;top:${y}px;transform:translate(-50%,-50%);padding:8px 14px;border-radius:999px;background:${kl};font-weight:700;font-size:14px;white-space:nowrap;box-shadow:0 6px 18px rgba(0,0,0,.35)">${t}</div>`;
  L.push({ titel: 'Communities', tekst: 'En bestaande communities, zoals een energiegemeenschap, een ondernemersclub of een sportfederatie, kunnen hun eigen ledendata koppelen aan de kaart. Zo worden hun leden meteen zichtbare kansen.',
    html: basis(`${deel(1, 'Lead Generator')}<h1 style="font-size:30px">Communities koppelen<br>hun <em>eigen data</em></h1>${regels('Energiegemeenschap', 'Ondernemersclub', 'Sportfederatie', ['Leden = zichtbare kansen op de kaart', 'pijl'])}`,
      { AB, breed: 520, merkTekst: DL[1], los: `<div style="position:absolute;right:70px;top:50%;transform:translateY(-50%);width:420px;height:360px">
        <svg width="420" height="360" style="position:absolute;inset:0">${[[80, 70], [340, 70], [80, 290], [340, 290]].map(([x, y]) => `<line x1="210" y1="180" x2="${x}" y2="${y}" stroke="rgba(5,176,80,.5)" stroke-width="2" stroke-dasharray="6 6"/>`).join('')}</svg>
        <div style="position:absolute;left:130px;top:100px;width:160px;height:160px;border-radius:50%;background:#1a2846;border:2px solid ${GROEN};display:flex;flex-direction:column;align-items:center;justify-content:center;box-shadow:0 0 40px rgba(5,176,80,.35)">${EB.ic('kompas', 34, GROEN, 2)}<span style="font-size:13px;font-weight:700;margin-top:6px">Lead Generator</span></div>
        ${knoop('Energiegemeenschap', 80, 70, GROEN)}${knoop('Ondernemersclub', 340, 70, GROEN)}${knoop('Sportfederatie', 80, 290, GROEN)}${knoop('Eigen ledenlijst', 340, 290, '#2c4a7a')}</div>` }) });

  // ── DEEL 2 · Het bezoek: drie adviseurs, drie invalshoeken
  const cel = (t, k) => `<div style="display:flex;gap:8px;align-items:center;font-size:14px">${EB.ic(k, 18, GROEN, 2.2)}${t}</div>`;
  L.push({ titel: 'Drie adviseurs, drie invalshoeken', tekst: 'Op het bezoek komen drie soorten adviseurs: voor laden en e-mobiliteit, voor energielevering, en voor energieadvies en financiering. Elk vertrekt vanuit zijn eigen vak, maar samen tonen ze drie kansen: eigen productie, e-mobility, en flexibiliteit met een batterij. Altijd in dezelfde app: Energie-Bezoek.',
    html: basis(`${deel(2, 'Het bezoek')}<h1 style="font-size:30px">Drie adviseurs,<br><em>drie invalshoeken</em>, één app</h1>
      <div style="display:flex;gap:14px;margin-top:22px;align-items:stretch">
        <div class="kaart" style="flex:1"><div style="font-size:12px;color:#9fb0c8;font-weight:700;letter-spacing:1.5px">DRIE ADVISEURS</div><div style="display:flex;flex-direction:column;gap:10px;margin-top:10px">${cel('Laden en e-mobiliteit', 'wagen')}${cel('Energielevering', 'bliksem')}${cel('Energieadvies en financiering', 'euro')}</div></div>
        <div style="align-self:center">${EB.ic('pijl', 30, GROEN, 2.4)}</div>
        <div class="kaart" style="flex:1;border-color:rgba(5,176,80,.55)"><div style="font-size:12px;color:#9fb0c8;font-weight:700;letter-spacing:1.5px">DRIE INVALSHOEKEN</div><div style="display:flex;flex-direction:column;gap:10px;margin-top:10px">${cel('Eigen productie (zon)', 'stabiel')}${cel('E-mobility (laden)', 'wagen')}${cel('Flex (batterij)', 'sturing')}</div></div></div>
      <div style="display:flex;align-items:center;gap:10px;margin-top:18px">${EB.ic('gsm', 22, GROEN, 2)}<span style="font-size:15px;font-weight:600">Allemaal in Energie-Bezoek</span>${EB.ic('pijl', 18, GROEN, 2.4)}${ecLogo(AB, 18)}</div>`, { AB, breed: BW, css: '.pn{padding:40px 64px}', merkTekst: DL[2] }) });
  metGsm('Eigen productie', `Eigen productie: na de locatie en het projectnummer legt de app panelen op elk dak van de site, met het vermogen en de opbrengst per jaar.`,
    `${deel(2, 'Eigen productie')}<h1 style="font-size:32px">Zon op<br>elk <em>dak</em></h1>${regels('Locatie bevestigen → projectnummer', `${D.kwp} kWp · ${D.mwh} MWh per jaar`, 'Uitgelijnd met de dakrand')}`, 'raw-03-zon', [0.015, 0.79, 0.97, 0.07], 2);
  metGsm('E-mobility', 'E-mobility: het wagenpark voor vier jaar, met de kost per honderd kilometer, en welke aansluiting en welk laadvermogen daarvoor nodig zijn. Bovenaan kies je laagspanning of middenspanning.',
    `${deel(2, 'E-mobility')}<h1 style="font-size:32px">Het wagenpark,<br><em>vier jaar</em> vooruit</h1>${regels('Kost per 100 km, met en zonder sturing', 'Aansluiting = energie, laadpalen = vermogen', 'LS of MS bovenaan')}`, 'raw-08-laden-ms', [0.0, 0.085, 1, 0.1], 2);
  metGsm('Flex: de cabine', 'Flex begint bij de aansluiting. Op de luchtfoto staan de middenspanningscabines in de buurt, met hun restcapaciteit. Tik de cabine van de klant aan, en de app weet dat het om middenspanning gaat.',
    `${deel(2, 'Flex')}<h1 style="font-size:32px">De cabine<br>van de <em>klant</em></h1>${regels('MS-cabines in de buurt', 'Restcapaciteit afname en injectie', 'Aantikken = middenspanning')}`, 'raw-07-cabine', [0.0, 0.145, 0.57, 0.17], 2);
  metGsm('Conclusie met batterij', 'De conclusie past op één scherm: de prijs per megawattuur, de kost per kilometer, het rendement, de terugverdientijd, en wat een batterij doet. Hier: vijfenzeventig kVA minder piek, en meer dan negentigduizend kilometer per jaar op eigen zon.',
    `${deel(2, 'Conclusie')}<h1 style="font-size:32px">Eén scherm,<br><em>vijf cijfers</em></h1>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-top:20px">
        <div class="kaart"><div style="font-size:12px;color:#9fb0c8;font-weight:600">STROOM</div><div class="n" style="font-size:22px;font-weight:800">€ 213 → € 127<span style="font-size:12px"> /MWh</span></div></div>
        <div class="kaart"><div style="font-size:12px;color:#9fb0c8;font-weight:600">RENDEMENT · TVT</div><div class="n" style="font-size:22px;font-weight:800">26,5 % · 4,9 j</div></div>
        <div class="kaart" style="grid-column:1/3;border-color:rgba(5,176,80,.6)"><div style="font-size:12px;color:#9fb0c8;font-weight:600">BATTERIJ · TYPISCH MS-BEDRIJF</div><div class="n" style="font-size:22px;font-weight:800">− 75 kVA piek · + 92.100 km/jaar op eigen zon</div></div></div>`, 'raw-09-conclusie-batt', [0.015, 0.455, 0.97, 0.1], 2);

  // ── DEEL 3 · Energie-Compas: factuur → profiel → ontwerp → offerte → uitvoering
  L.push({ titel: 'De afrekening', tekst: 'Iedereen wordt afgerekend op de afrekening. Daarom vraagt de app met één knop de afrekening op bij de boekhouder, met het dossieradres in kopie en het projectnummer in het onderwerp.',
    html: basis(`${deel(3, 'De offerte')}<h1 style="font-size:32px">Iedereen wordt afgerekend<br>op de <em>afrekening</em></h1>
      ${stappen('Eén knop in de conclusie', 'Mail naar de boekhouder', 'dossier@energie-compas.eu in kopie', 'Facturen vanzelf in het dossier')}`, { AB, breed: 600, los: gsmMail({ right: 140 }), merkTekst: DL[3] }) });
  const pijlrij = (...t) => `<div style="display:flex;align-items:center;gap:8px;margin-top:24px;flex-wrap:wrap">${t.map((x, i) => `<div class="kaart" style="padding:12px 14px;text-align:center;min-width:118px"><div style="font-size:12px;color:#9fb0c8;font-weight:700;letter-spacing:1px">${x[0]}</div><div style="font-size:15px;font-weight:700;margin-top:3px">${x[1]}</div></div>${i < t.length - 1 ? EB.ic('pijl', 20, GROEN, 2.4) : ''}`).join('')}</div>`;
  L.push({ titel: 'Eén factuur volstaat', tekst: 'In Energie-Compas volstaat die ene factuur. Ze levert het verbruiksprofiel, het ontwerp met zon, laden en batterij, en een uitvoerbare offerte. Met het mandaat voor de kwartierdata wordt het exact, en groeit het project jaar na jaar mee.',
    html: basis(`${deel(3, 'Energie-Compas')}<h1 style="font-size:32px">Eén factuur volstaat</h1>
      ${pijlrij(['STAP 1', 'Factuur'], ['STAP 2', 'Profiel'], ['STAP 3', 'Ontwerp'], ['STAP 4', 'Uitvoerbare offerte'])}
      <div class="sub" style="margin-top:22px">Exact met het mandaat voor de kwartierdata · groeipad jaar 1 tot 4</div>`, { AB, bg: 'kmo-transitie-4', pos: 'right center', breed: 760, merkTekst: DL[3] }) });
  L.push({ titel: 'Uitvoering onder toezicht', tekst: 'De uitvoering gebeurt door een EPC-bedrijf, onder toezicht van Energie-Compas. ECS Power installeert, EME bouwt het bord, Voltmaster levert de sturing, en Elindus levert de stroom, met toegang tot de spotmarkt en de onbalans.',
    html: basis(`${deel(3, 'Uitvoering')}<h1 style="font-size:30px">Realisatie door een EPC,<br><em>onder toezicht</em></h1>${team({ mt: 18 })}`, { AB, bg: 'kmo-transitie-3', pos: 'right center', breed: 660, merkTekst: DL[3] }) });

  // ── Conclusie
  const pr = (k, t, sub) => `<div class="kaart" style="padding:14px 16px;display:flex;gap:14px;align-items:center"><span style="flex:none;width:42px;height:42px;border-radius:11px;background:rgba(5,176,80,.16);display:flex;align-items:center;justify-content:center">${EB.ic(k, 24, GROEN, 2)}</span><div><div style="font-size:19px;font-weight:800">${t}</div><div style="font-size:13px;color:#b9c4d6;margin-top:2px">${sub}</div></div></div>`;
  L.push({ titel: 'Conclusie', tekst: 'Wat het verschil maakt? Minimale frictie. Effectieve en relevante touchpoints. Convenient voor de klant en voor de adviseur. En: simple makes volume.',
    html: basis(`<div class="ey">Conclusie</div><h1 style="font-size:32px">Simple makes <em>volume</em></h1>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-top:22px">${pr('check', 'Minimale frictie', 'Eén bezoek, één factuur')}${pr('gsm', 'Relevante touchpoints', 'Lead, bezoek, afrekening, offerte')}${pr('stabiel', 'Convenient', 'Voor klant en adviseur')}${pr('pijl', 'Simple makes volume', 'Elke adviseur, elke dag')}</div>`, { AB, breed: BW, css: '.pn{padding:40px 64px}' }) });
  L.push({ titel: 'Voor partners', tekst: 'En voor partners: no cure, no pay, en in je eigen merk, white label.',
    html: basis(`<div style="margin:auto 0"><div class="lgr">${ecLogo(AB, 28)}</div><div class="ey">Voor partners</div>
      <div style="font-size:46px;font-weight:800;line-height:1.15">No cure,<br>no pay.</div>
      <div style="margin-top:16px;font-size:28px;font-weight:700;color:${GROEN}">In je eigen merk: white label.</div></div>`, { AB, bg: 'w12-do', pos: 'left center', rechts: true }) });

  // ── Eindbeeld
  L.push({ titel: 'Slot', eind: true, tekst: 'Probeer het zelf. Start met een demo.',
    html: basis(`<div style="display:flex;height:100%;align-items:center;justify-content:space-between;gap:40px">
      <div><div class="lgr">${ecLogo(AB, 30)}</div>
        <div class="ey">Probeer het zelf</div><div style="font-size:56px;font-weight:800;line-height:1.05">Start met<br>een <span style="color:${GROEN}">demo</span></div>
        <div style="font-size:17px;color:#cdd6e3;margin-top:18px;line-height:1.5">Stuur <b style="color:#fff">demo</b> via WhatsApp naar<br><span class="n" style="font-size:24px;font-weight:700;color:#fff">+32 483 62 79 58</span></div>${poweredBy()}</div>
      <div style="text-align:center"><div style="background:#fff;border-radius:16px;padding:14px;width:236px;height:236px"><img src="${qr}" style="width:208px;height:208px;display:block"></div><div style="font-size:13px;color:#b9c4d6;margin-top:10px">Scan · WhatsApp demo</div></div></div>
      <div style="position:absolute;left:54px;bottom:22px;font-size:11px;color:#8193ad;letter-spacing:.5px">Stem gegenereerd met AI · Fluctus.net CVSO</div>`, { AB, breed: BW, merk: false, css: '.pn{padding:40px 90px 50px 90px}' }) });
  return L;
}
module.exports = { beelden, BW, BH };
