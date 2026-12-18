'use strict';
// Uitlegvideo «Energie-Compas» (UITLEG.energiecompas; ewb.js v1.10.0, Johan 01-12-2026) — één video, opgebouwd als
//   WHY (elektrificatie B2C/B2B, lagere en stabielere €/MWh en €/km; eerste stap klein, rendabel, juiste richting)
//   WHAT (drie begeleiders/verkopers: laden en e-mobiliteit, energielevering, energieadvies en financiering × drie invalshoeken:
//         eigen productie, e-mobility, flex/batterij)
//   HOW (de flow in grote lijnen: Lead Generator → Energie-Bezoek → afrekening → Energie-Compas → offerte → realisatie door een EPC
//        onder toezicht; daarna elke stap met schermen: Lead Generator, Energie-Bezoek (demo Kortrijk), mail naar de boekhouder,
//        Energie-Compas (demo DEMO Productie BV: factuur, resultaat, rooster, offertes))
//   BRANDING (eigen merk: app, rapport, mails; no cure no pay)
//   ONS GELOOF (de transitie houdt bedrijven relevant; convenience, extreme CX, value before reward).
// Schermen: fluctus-web ec-img/uitleg-leadgen/*, ec-img/uitleg-eb/raw-*, ec-img/uitleg-eb/ec-0N-* (EK-demo, 1280×767, niets bewaard).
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
  wagen: '<path d="M3 13l2-5h14l2 5v4H3z"/><circle cx="7.5" cy="17" r="1.6"/><circle cx="16.5" cy="17" r="1.6"/>',
  doc: '<path d="M6 3h8l4 4v14H6z"/><path d="M14 3v4h4M9 12h6M9 16h6"/>',
  vraag: '<circle cx="12" cy="12" r="9"/><path d="M9.5 9.5a2.5 2.5 0 1 1 3.5 2.3c-.6.3-1 .8-1 1.5V14M12 17h0"/>',
  grafiek: '<path d="M4 20V4M4 20h16M8 16l4-5 3 3 5-7"/>',
  bank: '<path d="M3 10l9-6 9 6M5 10v8M9.5 10v8M14.5 10v8M19 10v8M3 20h18"/>',
  procent: '<path d="M19 5L5 19"/><circle cx="7" cy="7" r="2.5"/><circle cx="17" cy="17" r="2.5"/>'
};
const ic = (k, s = 22, kl = '#fff', w = 1.8) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="${kl}" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round">${IC[k]}</svg>`;

const EB = require('./uitleg-eb.js');
const { D, gsm, gsmMail, groeipad } = EB;

// browserkader met een schermafbeelding; crop = [x, y, b, h] in pixels van de bron, mk = [x,y,b,h] in fracties van de uitsnede
function scherm(AB, pad, crop, url, mk, o = {}) {
  const [cx, cy, cw, ch] = crop, bw = o.bw || 1280, bh = o.bh || 767;
  const maxW = o.maxW || 600, maxH = o.maxH || 520, s = Math.min(maxW / cw, (maxH - 30) / ch), W = Math.round(cw * s), H = Math.round(ch * s);
  const m = mk ? `<div style="position:absolute;left:${Math.round(mk[0] * W) - 4}px;top:${30 + Math.round(mk[1] * H) - 4}px;width:${Math.round(mk[2] * W) + 8}px;height:${Math.round(mk[3] * H) + 8}px;border:3px solid ${GROEN};border-radius:9px;box-shadow:0 0 0 9999px rgba(1,4,9,.30),0 0 20px rgba(5,176,80,.7)"></div>` : '';
  return `<div style="position:absolute;right:${o.right != null ? o.right : 40}px;top:50%;transform:translateY(-50%);width:${W}px;background:#fff;border-radius:12px;overflow:hidden;box-shadow:0 22px 60px rgba(0,0,0,.55),0 0 0 1px rgba(255,255,255,.18)">
    <div style="height:30px;background:#e8ecf2;display:flex;align-items:center;gap:7px;padding:0 12px"><i style="width:10px;height:10px;border-radius:50%;display:block;background:#ff5f57"></i><i style="width:10px;height:10px;border-radius:50%;display:block;background:#febc2e"></i><i style="width:10px;height:10px;border-radius:50%;display:block;background:#28c840"></i><div style="flex:1;margin-left:10px;height:19px;border-radius:6px;background:#fff;color:#5b6b85;font-size:11px;line-height:19px;padding:0 10px;font-family:Arial,sans-serif;white-space:nowrap;overflow:hidden">${esc(url)}</div></div>
    <div style="position:relative;width:${W}px;height:${H}px;overflow:hidden"><img src="${AB}/ec-img/${pad}.jpg" style="position:absolute;left:${-Math.round(cx * s)}px;top:${-Math.round(cy * s)}px;width:${Math.round(bw * s)}px;height:${Math.round(bh * s)}px;max-width:none"></div>${m}</div>`;
}

function beelden({ AB, qr, link, lang }) {   // v1.14.0: lang = nl | fr | en (18-12: + de) (vertaallaag uitleg-i18n.js + woordenboek uitleg-ec-tr.js)
  const LINK = link || 'https://www.energie-compas.eu/bezoek', LINK_T = LINK.replace(/^https?:\/\/(www\.)?/, '').replace(/\?.*$/, '');   // v1.14.0: ?lang= enkel in de QR
  // v1.12.0: wat er in de Lead Generator klaarstaat (01-12-2026). Parkings = som «Laadpleinen» over alle gemeenten in de Lead Generator;
  // cabines = data/cabines.json (Fluvius, restcapaciteit); doelgroeplagen = scholen 7.897 + zorg 2.133 + sportclubs 1.632 + opdrachtencentrale 1.581.
  let _cab = 21168; try { _cab = require('./data/cabines.json').length || _cab; } catch (e) {}
  const LG = { parkings: 39675, gemeenten: 565, cabines: _cab, doelgroep: 7897 + 2133 + 1632 + 1581 };
  const nl = n => Number(n).toLocaleString('nl-BE');
  const L = [];
  const regel = (t, k = 'check') => `<div style="display:flex;gap:10px;align-items:center;font-size:15px;line-height:1.35">${EB.ic(k, 18, GROEN, 2.4)}<span>${t}</span></div>`;
  const regels = (...r) => `<div style="display:flex;flex-direction:column;gap:10px;margin-top:18px">${r.map(x => Array.isArray(x) ? regel(x[0], x[1]) : regel(x)).join('')}</div>`;
  const ey = t => `<div class="ey">${t}</div>`;
  const M = { why: 'ENERGIE-COMPAS · WHY', what: 'ENERGIE-COMPAS · WHAT', how: 'ENERGIE-COMPAS · HOW', brand: 'ENERGIE-COMPAS · BRANDING', geloof: 'ENERGIE-COMPAS · WAAROM WE GELOVEN' };
  const metGsm = (titel, tekst, inhoud, naam, mk) => L.push({ titel, tekst, html: basis(inhoud, { AB, breed: 600, los: gsm(AB, naam, mk, { right: 130 }), merkTekst: M.how }) });
  const metScherm = (titel, tekst, inhoud, pad, crop, url, mk, o = {}) => L.push({ titel, tekst, html: basis(inhoud, { AB, breed: o.breed || 440, los: scherm(AB, pad, crop, url, mk, o), merkTekst: M.how }) });
  const U_KAART = 'app.energie-compas.eu/apps/gemeentekaart · Roeselare', U_EK = 'energie-compas.eu/apps/ek · DEMO Productie BV';

  // ── Aankondiging
  L.push({ titel: 'Aankondiging', tekst: 'Energie-Compas: waarom het bestaat, wat het doet, hoe het werkt, stap voor stap, en waarom we erin geloven.',
    html: basis(`<div style="margin-top:auto;margin-bottom:auto">
      <div class="lgr">${ecLogo(AB, 30)}</div>
      <div class="ey">Uitleg · voor adviseurs en partners</div>
      <h1 style="font-size:42px">Energie-Compas</h1>
      <div class="sub">Van lead tot uitvoerbare offerte, en waarom we erin geloven.</div>
      <div style="display:flex;gap:8px;margin-top:22px;flex-wrap:wrap">${['Why', 'What', 'How', 'Branding', 'Ons geloof'].map(t => `<span class="chip">${t}</span>`).join('')}</div></div>`, { AB, bg: 'b00-basis', pos: 'center' }) });

  // ── WHY
  const kol = (k, kop, t) => `<div class="kaart" style="flex:1;padding:16px"><div style="display:flex;gap:10px;align-items:center">${EB.ic(k, 24, GROEN, 2)}<span style="font-size:17px;font-weight:700">${kop}</span></div><div style="font-size:13.5px;color:#cdd6e3;margin-top:8px;line-height:1.45">${t}</div></div>`;
  L.push({ titel: 'Why: elektrificatie', tekst: 'Waarom? Gezinnen en bedrijven elektrificeren: hun wagens, hun verwarming, hun processen. Wie dat slim doet, krijgt per megawattuur en per kilometer een lagere en stabielere prijs.',
    html: basis(`${ey('Why')}<h1 style="font-size:32px">Elektrificeren met een<br><em>lagere en stabielere</em> prijs</h1>
      <div style="display:flex;gap:12px;margin-top:22px">${kol('bouw', 'B2C', 'Gezinnen: wagen, warmtepomp, zon en een thuisbatterij.')}${kol('bord', 'B2B', 'Bedrijven: vloot, processen, zon, batterij en de aansluiting.')}</div>
      <div style="display:flex;gap:12px;margin-top:14px">${kol('euro', '€ per MWh', 'Lager en stabieler: minder afhankelijk van piekprijzen.')}${kol('wagen', '€ per km', 'Laden op goedkope uren en eigen zon.')}</div>`, { AB, bg: 'kmo-transitie-1', pos: 'right center', breed: 660, merkTekst: M.why }) });
  L.push({ titel: 'Why: eerste stap', tekst: 'De eerste stap is beter klein: rendabel, maar in de juiste richting. Daarna komt er elk jaar een stap bij, met meer wagens, meer zon of een batterij.',
    html: basis(`${ey('Why')}<h1 style="font-size:32px">De eerste stap: <em>klein</em>,<br>rendabel, juiste richting</h1>${groeipad()}
      <div class="sub" style="margin-top:22px">Jaar na jaar een stap: meer wagens · meer zon · een batterij</div>`, { AB, bg: 'w11-di', pos: 'left center', rechts: true, merkTekst: M.why }) });

  // ── WHAT: drie persona's × drie invalshoeken
  const cel = (t, k) => `<div style="display:flex;gap:8px;align-items:center;font-size:14.5px">${EB.ic(k, 18, GROEN, 2.2)}${t}</div>`;
  L.push({ titel: 'What: drie begeleiders, drie invalshoeken', tekst: 'Wat? Drie begeleiders: de adviseur voor laden en e-mobiliteit, de energieleverancier, en de energieadviseur voor advies en financiering. Elk vertrekt vanuit zijn eigen vak, maar samen tonen ze drie invalshoeken: eigen productie, e-mobility, en flex met een batterij.',
    html: basis(`${ey('What')}<h1 style="font-size:30px">Drie begeleiders,<br><em>drie invalshoeken</em></h1>
      <div style="display:flex;gap:14px;margin-top:22px;align-items:stretch">
        <div class="kaart" style="flex:1"><div style="font-size:12px;color:#9fb0c8;font-weight:700;letter-spacing:1.5px">DRIE BEGELEIDERS · VERKOPERS</div><div style="display:flex;flex-direction:column;gap:11px;margin-top:12px">${cel('Laden en e-mobiliteit', 'wagen')}${cel('Energielevering', 'bliksem')}${cel('Energieadvies en financiering', 'euro')}</div></div>
        <div style="align-self:center">${EB.ic('pijl', 30, GROEN, 2.4)}</div>
        <div class="kaart" style="flex:1;border-color:rgba(5,176,80,.55)"><div style="font-size:12px;color:#9fb0c8;font-weight:700;letter-spacing:1.5px">DRIE INVALSHOEKEN</div><div style="display:flex;flex-direction:column;gap:11px;margin-top:12px">${cel('Eigen productie · zon', 'zon')}${cel('E-mobility · laden', 'wagen')}${cel('Flex · batterij', 'sturing')}</div></div></div>`, { AB, breed: BW, css: '.pn{padding:40px 64px}', merkTekst: M.what }) });

  // ── HOW: de flow in grote lijnen
  const fs = [['kompas', 'Lead Generator', 'vinden en bellen'], ['gsm', 'Energie-Bezoek', 'de kansen ter plaatse'], ['bord', 'Afrekening', 'boekhouder, foto of klant'], ['sturing', 'Energie-Compas', 'profiel en ontwerp'], ['check', 'Offerte', 'per combinatie'], ['bouw', 'Realisatie', 'onder toezicht']];
  L.push({ titel: 'How: de flow', tekst: 'Hoe? In grote lijnen zes stappen. De Lead Generator vindt de bedrijven. Het Energie-Bezoek toont ter plaatse de kansen. De afrekening komt via de boekhouder, een foto of de klant zelf. Energie-Compas maakt het profiel en het ontwerp. Voor elke combinatie volgt meteen een uitvoerbare offerte, en onder ons toezicht realiseren geselecteerde installateurs het project.',
    html: basis(`${ey('How · de flow')}<h1 style="font-size:32px">Zes stappen,<br>van <em>lead tot realisatie</em></h1>
      <div style="display:flex;align-items:stretch;gap:6px;margin-top:26px">${fs.map((f, i) => `<div class="kaart" style="flex:1;padding:12px 8px;text-align:center"><div style="width:40px;height:40px;margin:0 auto;border-radius:11px;background:rgba(5,176,80,.16);display:flex;align-items:center;justify-content:center">${EB.ic(f[0], 22, GROEN, 2)}</div><div style="font-size:11px;color:#9fb0c8;font-weight:700;letter-spacing:1px;margin-top:8px">STAP ${i + 1}</div><div style="font-size:14px;font-weight:700;margin-top:2px">${f[1]}</div><div style="font-size:12px;color:#b9c4d6;margin-top:3px">${f[2]}</div></div>${i < fs.length - 1 ? `<div style="align-self:center">${EB.ic('pijl', 16, GROEN, 2.4)}</div>` : ''}`).join('')}</div>`, { AB, breed: BW, css: '.pn{padding:40px 50px}', merkTekst: M.how }) });

  // ── HOW: elke stap met schermen
  metScherm('Stap 1: Lead Generator', 'Stap één, de Lead Generator. Je werkt op bijna veertigduizend bedrijfsparkings in alle vijfhonderdvijfenzestig gemeenten, op ruim eenentwintigduizend middenspanningscabines met hun restcapaciteit in Vlaanderen, en op meer dan dertienduizend scholen, zorginstellingen, sportclubs en openbare besturen. Per gemeente zie je ook de bestaande laadpalen.',
    `${ey('Stap 1 · Lead Generator')}<h1 style="font-size:30px">Waar u op<br><em>kunt werken</em></h1>${regels([`<b>${nl(LG.parkings)}</b> bedrijfsparkings · ${nl(LG.gemeenten)} gemeenten`, 'wagen'], [`<b>${nl(LG.cabines)}</b> MS-cabines met restcapaciteit (Vlaanderen)`, 'bliksem'], [`<b>${nl(LG.doelgroep)}</b> scholen, zorg, sportclubs, openbare besturen`, 'bouw'], 'Bestaande laadpalen per gemeente')}`,
    'uitleg-leadgen/02-kaart', [0, 0, 1470, 800], U_KAART, [0, 0.07, 0.225, 0.93], { bw: 1470, bh: 800 });
  metScherm('Stap 1: verrijken en bellen', 'Met één klik verrijk je een plek met het bedrijf, het telefoonnummer en het zonnepotentieel van het dak. In de bellijst volg je elke lead op, tot een afspraak.',
    `${ey('Stap 1 · Lead Generator')}<h1 style="font-size:30px">Verrijken,<br><em>bellen</em>, opvolgen</h1>${regels(['Bedrijf, telefoon, website', 'tel'], ['kWp op het dak', 'zon'], 'Bellijst tot de afspraak')}`,
    'uitleg-leadgen/05-verrijkt', [0, 0, 1000, 648], U_KAART, [0.01, 0.48, 0.32, 0.43], { bw: 1000, bh: 648 });
  metGsm('Stap 2: start', 'Stap twee, het Energie-Bezoek op de smartphone. De app opent op Start, met al je projecten: zoeken op nummer, naam of gemeente, filteren op bezoek of compas, en met één tik een nieuw project.',
    `${ey('Stap 2 · Energie-Bezoek')}<h1 style="font-size:32px">Start: al je<br><em>projecten</em></h1>${regels('Zoeken op nummer, naam, gemeente', 'Filter: Bezoek en/of Compas', '«Nieuw project» of verder met een bestaand', 'Compas-link opent het dossier')}`, 'raw-10-start', [0.0, 0.055, 1, 0.165]);
  metGsm('Stap 2: het bezoek', 'Zet het vizier op het gebouw en bevestig: het bezoek krijgt meteen een projectnummer, en zon, laden en de aansluiting komen bij dat project.',
    `${ey('Stap 2 · Energie-Bezoek')}<h1 style="font-size:32px">Vizier op het gebouw,<br>meteen een <em>projectnummer</em></h1>${regels('Adres of «Hier»', 'Bevestig de locatie', 'Projectnummer linksboven')}`, 'raw-02-project', [0.015, 0.008, 0.215, 0.03]);
  metGsm('Stap 2: eigen productie', 'Eigen productie: de app legt panelen op elk dak van de site, met het vermogen en de opbrengst per jaar.',
    `${ey('Stap 2 · Eigen productie')}<h1 style="font-size:32px">Zon op<br>elk <em>dak</em></h1>${regels(`${D.kwp} kWp · ${D.mwh} MWh per jaar`, 'Uitgelijnd met de dakrand', 'Zone vergeten? Zelf toevoegen')}`, 'raw-03-zon', [0.015, 0.79, 0.97, 0.07]);
  metGsm('Stap 2: e-mobility', 'E-mobility: het wagenpark voor vier jaar, met de kost per honderd kilometer, en de aansluiting en het laadvermogen die daarvoor nodig zijn.',
    `${ey('Stap 2 · E-mobility')}<h1 style="font-size:32px">Het wagenpark,<br><em>vier jaar</em> vooruit</h1>${regels('Kost per 100 km, met en zonder sturing', 'Aansluiting = energie, laadpalen = vermogen', 'LS of MS')}`, 'raw-08-laden-ms', [0.0, 0.085, 1, 0.1]);
  metGsm('Stap 2: flex', 'Flex begint bij de aansluiting: op de luchtfoto staan de middenspanningscabines in de buurt, en je tikt de cabine van de klant aan, zodat de app weet dat het om middenspanning gaat.',
    `${ey('Stap 2 · Flex')}<h1 style="font-size:32px">De cabine<br>van de <em>klant</em></h1>${regels('MS-cabines in de buurt', 'Restcapaciteit afname en injectie', 'Aantikken = middenspanning')}`, 'raw-07-cabine', [0.0, 0.145, 0.57, 0.17]);
  metGsm('Stap 2: conclusie', 'De conclusie past op één scherm: de prijs per megawattuur, de kost per kilometer, het rendement, de terugverdientijd, en wat een batterij doet aan de piek en aan de kilometers op eigen zon.',
    `${ey('Stap 2 · Conclusie')}<h1 style="font-size:32px">Eén scherm,<br><em>vijf cijfers</em></h1>${regels('€ 213 → € 127 per MWh', 'Rendement 26,5 % · 4,9 jaar', ['Batterij: − 75 kVA piek', 'sturing'], ['+ 92.100 km/jaar op eigen zon', 'zon'])}`, 'raw-09-conclusie-batt', [0.015, 0.095, 0.97, 0.47]);
  // v1.14.0 (Johan 03-12): de afrekening op drie manieren — boekhouder, foto van de factuur op tafel, of de klant mailt factuur/profiel naar het project
  const weg = (n, k, kop, t) => `<div class="kaart" style="padding:11px 14px;display:flex;gap:12px;align-items:center"><span style="flex:none;width:30px;height:30px;border-radius:50%;background:${GROEN};display:flex;align-items:center;justify-content:center;font-weight:800;font-size:14px">${n}</span><span style="flex:none">${ic(k, 22, GROEN, 2)}</span><div><div style="font-size:15.5px;font-weight:700">${kop}</div><div style="font-size:12.5px;color:#cdd6e3;margin-top:2px;line-height:1.4">${t}</div></div></div>`;
  L.push({ titel: 'Stap 3: de afrekening', tekst: 'Stap drie. Iedereen wordt afgerekend op de afrekening, en die krijg je op drie manieren. Met één knop gaat er een mail naar de boekhouder. Ligt de factuur op tafel, dan fotografeer je ze meteen, alle pagina\'s samen. Of de klant krijgt een mail, en antwoordt met zijn factuur of zijn verbruiksprofiel, met het projectnummer in het onderwerp. Alles komt vanzelf in het dossier, en de klant krijgt de bevestiging dat zijn project op het platform staat, in MijnEC.',
    html: basis(`${ey('Stap 3 · Afrekening')}<h1 style="font-size:30px">Iedereen wordt afgerekend<br>op de <em>afrekening</em></h1>
      <div style="display:flex;flex-direction:column;gap:9px;margin-top:18px">${weg(1, 'mail', 'Mail naar de boekhouder', 'Eén knop, de klant in cc')}${weg(2, 'foto', 'Foto van de factuur op tafel', 'Alle pagina\'s samen, uit de fotobibliotheek')}${weg(3, 'doc', 'De klant mailt naar het project', 'Factuur of verbruiksprofiel, projectnummer in het onderwerp')}</div>
      <div style="font-size:13.5px;color:#b9c4d6;margin-top:14px;line-height:1.45">Alles vanzelf in het dossier · de klant ziet zijn project in MijnEC</div>`, { AB, breed: 600, los: gsmMail({ right: 140 }), merkTekst: M.how }) });
  metScherm('Stap 4: de factuur in Energie-Compas', 'Stap vier, Energie-Compas. De factuur wordt gelezen: het verbruik, het toegangsvermogen, de spanning. Met het mandaat volgt het echte kwartierprofiel.',
    `${ey('Stap 4 · Energie-Compas')}<h1 style="font-size:30px">De factuur,<br><em>gelezen</em></h1>${regels('Jaarverbruik en toegangsvermogen', 'Laagspanning of middenspanning', 'Met het mandaat: het kwartierprofiel')}`,
    'uitleg-eb/ec-01-factuur', [170, 95, 940, 672], U_EK, [0.02, 0.62, 0.96, 0.25]);
  metScherm('Stap 4: het ontwerp', 'Uit die ene factuur volgt het ontwerp: hier honderdvijftig kilowattpiek zon, een batterij van tweehonderdvijftig kilowattuur, en slim laden voor zesenveertig wagens. Vierenvijftigduizend euro besparing per jaar, terugverdiend in minder dan vier jaar.',
    `${ey('Stap 4 · Energie-Compas')}<h1 style="font-size:30px">Eén factuur,<br>een <em>ontwerp</em></h1>${regels('€ 54k besparing per jaar', 'Terugverdiend in 3,9 jaar', ['150 kWp · 250 kWh · 46 EV’s', 'zon'], ['Past op 130 kVA', 'stabiel'])}`,
    'uitleg-eb/ec-02-resultaat', [170, 92, 940, 560], U_EK, [0.02, 0.37, 0.96, 0.45]);
  const kchip = t => `<span style="display:inline-flex;padding:6px 11px;border-radius:999px;font-size:13px;font-weight:600;background:rgba(5,176,80,.16);border:1px solid rgba(5,176,80,.55)">${t}</span>`;
  metScherm('Stap 5: interactief rooster', 'Het rooster is interactief. Tik een combinatie van zon en batterij aan, en het hele ontwerp rekent mee. Elke combinatie beoordeel je op acht KPI\'s: de investering, de terugverdientijd, het rendement, de besparing per jaar, de factuur erna, de kost per megawattuur, de batterijcycli en de loadfactor.',
    `${ey('Stap 5 · Energie-Compas')}<h1 style="font-size:30px">Een interactief rooster,<br><em>acht KPI's</em></h1><div style="display:flex;flex-wrap:wrap;gap:8px;margin-top:20px;max-width:430px">${["Investering", "Terugverdientijd", "Rendement", "Besparing per jaar", "Factuur erna", "Kost per MWh", "Batterijcycli", "Loadfactor"].map(kchip).join('')}</div><div class="sub" style="font-size:14px">Tik een cel: ontwerp, rapport en offerte volgen.</div>`,
    'uitleg-eb/ec-03-rooster', [170, 92, 940, 675], U_EK, null);
  metScherm('Stap 5: offerte per combinatie', 'In het rooster kies je zelf een combinatie van zon en batterij. En we wachten niet op offertes: voor elke combinatie maakt Energie-Compas meteen een uitvoerbare offerte die beantwoordt aan het lastenboek.',
    `${ey('Stap 5 · Offerte')}<h1 style="font-size:30px">Voor elke combinatie<br>een <em>uitvoerbare offerte</em></h1>${regels('Zon × batterij in één rooster', 'Offerte volgens het lastenboek', 'Niet wachten op offertes')}`,
    'uitleg-eb/ec-03-rooster', [170, 92, 940, 675], U_EK, [0.02, 0.66, 0.96, 0.33]);
  const waarde = (t, kl) => `<span style="display:inline-flex;padding:6px 12px;border-radius:999px;font-size:13.5px;font-weight:600;background:${kl ? 'rgba(91,155,213,.18)' : 'rgba(5,176,80,.16)'};border:1px solid ${kl ? 'rgba(91,155,213,.6)' : 'rgba(5,176,80,.55)'}">${t}</span>`;
  const blokR = (k, kop, t, extra) => `<div class="kaart" style="padding:14px 16px"><div style="display:flex;gap:10px;align-items:center">${EB.ic(k, 22, GROEN, 2)}<span style="font-size:16px;font-weight:700">${kop}</span></div><div style="font-size:13px;color:#cdd6e3;margin-top:6px;line-height:1.45">${t}</div>${extra || ''}</div>`;
  // v1.13.0: de waarde in het ontwerp — drie voorspelbare waarden + onbalans als extra
  const vb = (t, sub, h, kl) => `<div style="height:${h}px;border-radius:10px;padding:10px 14px;display:flex;flex-direction:column;justify-content:center;${kl === 'x' ? 'border:2px dashed rgba(91,155,213,.9);background:rgba(91,155,213,.14)' : 'background:rgba(5,176,80,.' + kl + ');border:1px solid rgba(5,176,80,.6)'}"><div style="font-size:16px;font-weight:700">${t}</div><div style="font-size:12.5px;color:#cdd6e3">${sub}</div></div>`;
  L.push({ titel: 'Waarde: drie plus één', tekst: 'Het ontwerp steunt op drie voorspelbare waarden: zelfconsumptie, piekmanagement en arbitrage op de spotmarkt. Dat geeft gezonde ontwerpen met goede rendementen. Onbalans komt daar bovenop, als extra winst die de businesscase niet nodig heeft. En met winst in elke stap wordt elke volgende stap meteen veel veiliger.',
    html: basis(`${ey('Energie-Compas · de waarde')}<h1 style="font-size:30px">Drie voorspelbare waarden,<br>onbalans als <em>extra winst</em></h1>
      <div class="sub" style="font-size:15px;max-width:440px">Gezonde ontwerpen met goede rendementen. Winst in elke stap maakt de volgende stap veiliger.</div>`,
      { AB, breed: 560, merkTekst: M.how, los: `<div style="position:absolute;right:70px;top:50%;transform:translateY(-50%);width:400px;display:flex;flex-direction:column;gap:8px">
        ${vb('Onbalans', 'extra winst, bovenop de businesscase', 70, 'x')}
        ${vb('Arbitrage spotmarkt', 'goedkoop laden, duur gebruiken', 74, '30')}
        ${vb('Piekmanagement', 'lagere piek, lager capaciteitstarief', 74, '22')}
        ${vb('Zelfconsumptie', 'eigen zon in eigen verbruik', 74, '16')}
        <div style="display:flex;justify-content:space-between;font-size:12px;color:#9fb0c8;margin-top:4px"><span>voorspelbaar: de businesscase</span><span>+ windfall</span></div></div>` }) });
  const dk = (k, t, sub) => `<div class="kaart" style="padding:14px 16px;display:flex;gap:12px;align-items:flex-start"><span style="flex:none;width:40px;height:40px;border-radius:11px;background:rgba(5,176,80,.16);display:flex;align-items:center;justify-content:center">${ic(k, 22, GROEN, 2)}</span><div><div style="font-size:16px;font-weight:700;line-height:1.25">${t}</div><div style="font-size:12.5px;color:#cdd6e3;margin-top:3px;line-height:1.4">${sub}</div></div></div>`;
  L.push({ titel: 'Documenten', tekst: 'En alles staat op papier. De conclusies op één A4. De vier cruciale antwoorden, in evenwichtige veelgestelde vragen. Een uitgebreid energierapport, en een profielanalyse waarmee de klant zelf leert begrijpen hoe zijn systeem voor hem gaat werken. Daarbij een bankdossier en een dossier voor de verhoogde investeringsaftrek.',
    html: basis(`${ey('Energie-Compas · documenten')}<h1 style="font-size:30px">Alles op <em>papier</em>,<br>klaar voor de beslissing</h1>
      <div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:12px;margin-top:22px">
        ${dk('doc', 'Conclusies op één A4', 'Het advies in één oogopslag')}
        ${dk('vraag', 'Vier cruciale antwoorden', 'Evenwichtige veelgestelde vragen')}
        ${dk('doc', 'Energierapport', 'Uitgebreid, per combinatie')}
        ${dk('grafiek', 'Profielanalyse', 'De klant begrijpt hoe zijn systeem werkt')}
        ${dk('bank', 'Bankdossier', 'Voor de financiering')}
        ${dk('procent', 'Investeringsaftrek', 'Dossier voor de verhoogde aftrek')}</div>`, { AB, breed: BW, merkTekst: M.how, css: '.pn{padding:40px 70px 50px 70px}' }) });
  L.push({ titel: 'Stap 6: realisatie', tekst: 'Stap zes, de realisatie. Onder ons toezicht voeren geselecteerde installateurs elk project met kwaliteit en zorg uit. Wij maken de offertes, bouwen de intelligentie in een ontkoppelbord dat meegroeit, en zetten de sturing op die alle waarde vangt: zelfconsumptie, piekvermogen en de spotmarkt. Via afspraken die we met de leveranciers vastzetten, benut ze ook intraday, onbalans en andere flexdiensten.',
    html: basis(`${ey('Stap 6 · Realisatie')}<h1 style="font-size:30px">Uitgevoerd met kwaliteit<br>en zorg, <em>onder toezicht</em></h1>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-top:20px">
        ${blokR('bouw', 'Geselecteerde installateurs', 'Kwaliteit en zorg, onder toezicht van Energie-Compas.')}
        ${blokR('bord', 'Intelligent ontkoppelbord', 'Wij bouwen de intelligentie in het bord; het groeit mee met elke stap.')}
        <div style="grid-column:1/3">${blokR('sturing', 'Sturing die alle waarde vangt', '', `<div style="display:flex;gap:8px;flex-wrap:wrap;margin-top:10px">${waarde('Zelfconsumptie')}${waarde('Piekvermogen')}${waarde('Spotmarkt')}<span style="align-self:center;font-size:12.5px;color:#9fb0c8;margin:0 4px">met afspraken met de leverancier</span>${waarde('Intraday', 1)}${waarde('Onbalans', 1)}${waarde('Andere flexdiensten', 1)}</div>`)}</div></div>`,
      { AB, breed: 760, bg: 'kmo-transitie-3', pos: 'right center', merkTekst: M.how }) });

  // ── BRANDING
  const br = (k, t, sub) => `<div class="kaart" style="padding:14px 16px;display:flex;gap:14px;align-items:center"><span style="flex:none;width:42px;height:42px;border-radius:11px;background:rgba(5,176,80,.16);display:flex;align-items:center;justify-content:center">${EB.ic(k, 24, GROEN, 2)}</span><div><div style="font-size:18px;font-weight:800">${t}</div><div style="font-size:13px;color:#b9c4d6;margin-top:2px">${sub}</div></div></div>`;
  L.push({ titel: 'Branding', tekst: 'Alles kan in je eigen merk: de app, het rapport en de mails, met je logo en je kleuren. En voor partners geldt: no cure, no pay.',
    html: basis(`${ey('Branding')}<h1 style="font-size:32px">In je <em>eigen merk</em></h1>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-top:22px">${br('gsm', 'De app', 'Energie-Bezoek met je logo')}${br('bord', 'Het rapport', 'Je kleuren, je naam')}${br('mail', 'De mails', 'Naar je klant, in je stijl')}${br('check', 'No cure, no pay', 'Je betaalt bij resultaat')}</div>`, { AB, breed: BW, css: '.pn{padding:40px 64px}', merkTekst: M.brand }) });

  L.push({ titel: 'Branding: uw eigen app', tekst: 'Met het tandwiel maak je de app helemaal de jouwe: je naam, je kleur en je logo, dat meteen ook het icoon op het beginscherm wordt. Open je eigen link op de smartphone. Op een iPhone kies je Delen en dan Zet op beginscherm, op Android kies je App installeren, en de app staat tussen je andere apps.',
    html: basis(`${ey('Branding · uw eigen app')}<h1 style="font-size:30px">Uw naam, uw logo,<br>op het <em>beginscherm</em></h1>${regels('Tandwiel: naam, kleur en logo', 'Uw logo wordt het icoon', 'iPhone: Delen → Zet op beginscherm', 'Android: App installeren')}<div class="sub" style="font-size:13px;margin-top:14px">Logo: vierkant beeldmerk, PNG of JPG, minstens 512 × 512 px, donker op wit of transparant.</div>`, { AB, breed: 600, los: gsm(AB, 'raw-11-merk', [0.0, 0.555, 1, 0.44], { right: 130 }), merkTekst: M.brand }) });

  // ── ONS GELOOF
  L.push({ titel: 'Ons geloof', tekst: 'Waarom doen we dit? We geloven dat de transitie bedrijven helpt om relevant te zijn, en relevant te blijven: met energie die goedkoper, stabieler en meer van henzelf is.',
    html: basis(`<div style="margin:auto 0"><div class="lgr">${ecLogo(AB, 28)}</div>${ey('Waarom we geloven')}
      <div style="font-size:38px;font-weight:800;line-height:1.2">De transitie houdt<br>bedrijven <span style="color:${GROEN}">relevant</span>.</div>
      <div style="margin-top:18px;font-size:19px;color:#dfe6f0;line-height:1.5">Energie die goedkoper, stabieler<br>en meer van henzelf is.</div></div>`, { AB, bg: 'kmo-transitie-3', pos: 'right center', breed: 620, merkTekst: M.geloof }) });
  const kz = (t, sub) => `<div class="kaart" style="padding:16px;flex:1"><div style="font-size:21px;font-weight:800;color:${GROEN}">${t}</div><div style="font-size:13.5px;color:#cdd6e3;margin-top:6px;line-height:1.45">${sub}</div></div>`;
  L.push({ titel: 'Onze keuzes', tekst: 'Daarom kozen we voor convenience, voor een extreme klantervaring, en voor value before reward: eerst tonen wat het oplevert, en pas daarna verdienen we.',
    html: basis(`${ey('Waarom we zo kozen')}<h1 style="font-size:32px">Eerst waarde,<br>dan <em>beloning</em></h1>
      <div style="display:flex;gap:12px;margin-top:22px">${kz('Convenience', 'Eén bezoek, één factuur, geen gedoe.')}${kz('Extreme CX', 'Elke stap helder, snel en mooi, voor klant en adviseur.')}${kz('Value before reward', 'Eerst tonen wat het oplevert, pas daarna verdienen we.')}</div>`, { AB, bg: 'w12-do', pos: 'left center', rechts: true, breed: 720, merkTekst: M.geloof }) });

  // ── Eindbeeld (v1.11.0): eindpunt = de Energie-Bezoek-link, klikken of QR scannen
  L.push({ titel: 'Slot', eind: true, tekst: 'Probeer het zelf: scan de QR-code met uw iPhone of smartphone, of tik op de link, en open het Energie-Bezoek.',
    html: basis(`<div style="display:flex;height:100%;align-items:center;justify-content:space-between;gap:40px">
      <div><div class="lgr">${ecLogo(AB, 30)}</div>
        <div class="ey">Probeer het zelf</div><div style="font-size:54px;font-weight:800;line-height:1.05">Open het<br><span style="color:${GROEN}">Energie-Bezoek</span></div>
        <div style="font-size:17px;color:#cdd6e3;margin-top:18px;line-height:1.5">Scan met uw iPhone of smartphone<br><span class="n" style="font-size:26px;font-weight:700;color:#fff">${LINK_T}</span></div><div style="font-size:13px;color:#9fb0c8;margin-top:16px;line-height:1.5">Offertes · sturing · intelligent ontkoppelbord · afspraken met leveranciers</div></div>
      <div style="text-align:center"><div style="background:#fff;border-radius:16px;padding:14px;width:236px;height:236px"><img src="${qr}" style="width:208px;height:208px;display:block"></div><div style="font-size:13px;color:#b9c4d6;margin-top:10px">Scan · Energie-Bezoek</div></div></div>
      <div style="position:absolute;left:54px;bottom:22px;font-size:11px;color:#8193ad;letter-spacing:.5px">Stem gegenereerd met AI · Fluctus.net CVSO</div>`, { AB, breed: BW, merk: false, css: '.pn{padding:40px 90px 50px 90px}' }) });
  if (lang === 'fr' || lang === 'en' || lang === 'de') {   // v1.1.0 (18-12): + de
    const r = require('./uitleg-i18n.js').vertaalScenes(L, lang, require('./uitleg-ec-tr.js').W[lang]);
    if (r.ontbrekend.length) console.warn(`[uitleg-ec] ${lang}: ${r.ontbrekend.length} tekst(en) zonder vertaling:`, r.ontbrekend.slice(0, 10).join(' | '));
    beelden.ontbrekend = r.ontbrekend; return r.L;
  }
  return L;
}
module.exports = { beelden, BW, BH };
