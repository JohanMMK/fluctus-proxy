'use strict';
// Uitlegvideo «Eén app, twee sporen» (UITLEG.partners; ewb.js v1.8.0, Johan 01-12-2026) — vervangt «Drie deuren, twee sporen».
// Publiek: energieverkopers (levering, € per MWh) en verkopers van laadoplossingen (EV, € per 100 km). Beiden gebruiken de
// smartphone-app Energie-Bezoek → afrekening via de boekhouder → Energie-Compas → één team voor implementatie en exploitatie:
// Energie-Compas (analyse/ontwerp), ECS Power (installatie), EME (bord), Voltmaster (sturing, SLA), Elindus (levering).
// Bewijzen: stabiliteit en/of betere €/MWh en/of betere km-kost. Schermafbeeldingen + cijfers: zie uitleg-eb.js.
// Adressen en telefoonnummers staan enkel in beeld en worden niet uitgesproken.

const { BW, BH } = require('./uitleg-flows.js');
const GROEN = '#05B050', BL_GROEN = '#6BAE41', NAVY = '#101a30', NAVY2 = '#1a2846', HW = '#5b9bd5';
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
.lg{height:26px;display:block}.lgr{display:flex;gap:18px;align-items:center;margin-bottom:20px}
.ey{display:flex;align-items:center;gap:10px;color:${GROEN};font-weight:600;letter-spacing:2.5px;text-transform:uppercase;font-size:13px;margin-bottom:12px}
.ey:before{content:'';width:3px;height:16px;background:${GROEN};display:block}
h1{font-size:34px;line-height:1.14;font-weight:700;letter-spacing:-.3px}
h1 em{font-style:normal;color:${GROEN}}
.sub{font-size:16px;color:#b9c4d6;line-height:1.5;margin-top:12px}
.band{position:absolute;left:0;right:0;bottom:0;height:6px;background:${GROEN}}
.merk{position:absolute;${rechts ? 'right:46px' : 'left:54px'};bottom:22px;font-size:11px;font-weight:700;letter-spacing:1.5px;color:#9fb0c8}
.kaart{background:rgba(255,255,255,.06);border:1px solid rgba(255,255,255,.13);border-radius:14px;padding:14px 16px}
.chip{display:inline-flex;align-items:center;gap:8px;padding:7px 14px;border-radius:999px;background:rgba(5,176,80,.14);border:1px solid rgba(5,176,80,.55);color:#dff7e8;font-size:14px;font-weight:600}
.n{font-variant-numeric:tabular-nums}
.wm{font-weight:700;font-size:15px;letter-spacing:.3px;color:#fff}
${o.css || ''}</style></head><body><div class="sl"></div>${o.los || ''}<div class="pn">${inhoud}</div>${o.merk === false ? '' : `<div class="merk">ENERGIE-COMPAS</div>`}<div class="band"></div></body></html>`;
}
const ecLogo = (AB, h = 26) => `<img class="lg" style="height:${h}px" src="${AB}/apps/ec-logo-dark.png">`;
const blLogo = (AB, h = 30) => `<img class="lg" style="height:${h}px" src="${AB}/apps/bl/betere-lader-logo-wit.svg">`;

// eenvoudige lijn-iconen (geen emoji: Chromium op de server heeft geen emoji-lettertype)
const IC = {
  stekker: '<path d="M9 2v6M15 2v6M6 8h12v4a6 6 0 0 1-12 0zM12 18v4" />',
  batterij: '<rect x="3" y="7" width="16" height="10" rx="2"/><path d="M21 11v2M7 10v4M11 10v4"/>',
  zon: '<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/>',
  mail: '<rect x="3" y="5" width="18" height="14" rx="2"/><path d="M3 7l9 6 9-6"/>',
  check: '<path d="M5 12l5 5 9-10"/>',
  pijl: '<path d="M5 12h14M13 6l6 6-6 6"/>',
  tel: '<path d="M5 4h4l2 5-2.5 1.5a11 11 0 0 0 5 5L15 13l5 2v4a2 2 0 0 1-2 2A16 16 0 0 1 3 6a2 2 0 0 1 2-2"/>',
  kaart: '<path d="M9 4L3 6v14l6-2 6 2 6-2V4l-6 2z"/><path d="M9 4v14M15 6v14"/>',
  data: '<path d="M4 19V9M10 19V5M16 19v-7M22 19H2"/>',
  contract: '<path d="M7 3h8l4 4v14H7z"/><path d="M15 3v4h4M10 12h6M10 16h6"/>',
  gsm: '<rect x="7" y="2" width="10" height="20" rx="2"/><path d="M11 18h2"/>'
};
const ic = (k, s = 22, kl = '#fff', w = 1.8) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="${kl}" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round">${IC[k]}</svg>`;

// tijdlijn vóór · tijdens · na het bezoek (actief = indexen)
function tijdlijn(actief, labels = ['Vóór het bezoek', 'Tijdens het bezoek', 'Na het bezoek']) {
  const punt = (t, i) => { const a = actief.includes(i); return `<div style="flex:1;text-align:center;position:relative;z-index:1">
    <div style="width:${a ? 22 : 14}px;height:${a ? 22 : 14}px;border-radius:50%;margin:${a ? 0 : 4}px auto 0;background:${a ? GROEN : '#4a5a74'};box-shadow:${a ? '0 0 0 6px rgba(5,176,80,.22)' : 'none'}"></div>
    <div style="font-size:12.5px;margin-top:8px;font-weight:${a ? 700 : 500};color:${a ? '#fff' : '#8193ad'}">${t}</div></div>`; };
  return `<div style="position:relative;display:flex;margin-top:22px;width:470px">
    <div style="position:absolute;left:16%;right:16%;top:10px;height:2px;background:#3a4a63"></div>${labels.map(punt).join('')}</div>`;
}
const regel = (k, t, kl = GROEN) => `<div style="display:flex;gap:11px;align-items:center;font-size:15.5px;line-height:1.35">${ic(k, 20, kl, 2.2)}<span>${t}</span></div>`;

const EB = require('./uitleg-eb.js');
const { D, gsm, gsmMail, bewijzen, team, poweredBy } = EB;

function beelden({ AB, qr }) {
  const L = [];
  const regel = (t, k = 'check') => `<div style="display:flex;gap:10px;align-items:center;font-size:15px;line-height:1.35">${ic(k, 18, GROEN, 2.4)}<span>${t}</span></div>`;
  const regels = (...r) => `<div style="display:flex;flex-direction:column;gap:10px;margin-top:20px">${r.map(x => regel(x)).join('')}</div>`;
  const stap = (n, t) => `<div style="display:flex;gap:11px;align-items:flex-start"><span style="flex:none;width:26px;height:26px;border-radius:50%;background:${GROEN};display:flex;align-items:center;justify-content:center;font-weight:700;font-size:13px">${n}</span><span style="font-size:15px;line-height:1.35;padding-top:2px">${t}</span></div>`;
  const stappen = (...r) => `<div style="display:flex;flex-direction:column;gap:11px;margin-top:20px">${r.map((t, i) => stap(i + 1, t)).join('')}</div>`;
  const metGsm = (titel, tekst, inhoud, naam, mk, o = {}) => L.push({ titel, tekst, html: basis(inhoud, { AB, breed: 600, los: gsm(AB, naam, mk, { right: 130 }), ...o }) });

  // 1 · Aankondiging
  L.push({ titel: 'Aankondiging', tekst: 'In drie minuten zie je hoe een energieverkoper en een verkoper van laadoplossingen met dezelfde app op hun smartphone een klant naar een ontwerp brengen, en wie daarna de uitvoering en de exploitatie draagt.',
    html: basis(`<div style="margin-top:auto;margin-bottom:auto">
      <div class="lgr">${ecLogo(AB, 30)}</div>
      <div class="ey">Uitleg · voor verkopers</div>
      <h1 style="font-size:40px">Eén app,<br><em>twee sporen</em></h1>
      <div class="sub">Energieverkoper of verkoper van laadoplossingen: met Energie-Bezoek naar één ontwerp, uitgevoerd en geëxploiteerd door één team.</div>
      <div style="display:flex;gap:10px;margin-top:22px;flex-wrap:wrap"><span class="chip">€ per MWh</span><span class="chip">€ per 100 km</span><span class="chip">Stabiliteit</span></div></div>`, { AB, bg: 'b00-basis', pos: 'center' }) });

  // 2 · Twee sporen, één app
  const kol = (k, kop, sub, pnt, kl) => `<div class="kaart" style="flex:1;border-color:${kl};padding:16px"><div style="display:flex;gap:10px;align-items:center">${ic(k, 24, kl, 2)}<span style="font-size:16px;font-weight:700">${kop}</span></div>
    <div style="font-size:13px;color:#b9c4d6;margin-top:4px">${sub}</div><div style="display:flex;flex-direction:column;gap:6px;margin-top:10px">${pnt.map(t => `<div style="font-size:13.5px;display:flex;gap:7px;align-items:center">${ic('check', 14, kl, 2.6)}${t}</div>`).join('')}</div></div>`;
  L.push({ titel: 'Twee sporen, één app', tekst: 'Twee verkopers, één klant. De energieverkoper praat over het contract en de prijs per megawattuur. De verkoper van laadoplossingen praat over wagens, laadpalen en de kost per kilometer. Met Energie-Bezoek gebruiken ze allebei dezelfde app, en komen ze uit in hetzelfde dossier.',
    html: basis(`<div class="ey">Twee sporen</div><h1 style="font-size:32px">Twee verkopers,<br>één <em>dossier</em></h1>
      <div style="display:flex;gap:12px;margin-top:22px">${kol('contract', 'Energieverkoper', 'contract en levering', ['Prijs per MWh', 'Spot en onbalans', 'Factuur en profiel'], '#5b9bd5')}${kol('stekker', 'Laadoplossingen', 'wagens en laadpalen', ['Kost per 100 km', 'Laadvermogen', 'Groei van de vloot'], GROEN)}</div>
      <div style="display:flex;align-items:center;gap:12px;margin-top:18px">${ic('gsm', 22, GROEN, 2)}<span style="font-size:15px;font-weight:600">Allebei met Energie-Bezoek</span>${ic('pijl', 18, GROEN, 2.4)}${ecLogo(AB, 18)}</div>`, { AB, bg: 'kmo-transitie-1', pos: 'right center', breed: 640 }) });

  // 3 · Spoor energie
  metGsm('Spoor energie: € per MWh', 'Voor de energieverkoper telt de prijs per megawattuur. Met zon op het dak en slim sturen zie je tijdens het bezoek hoeveel goedkoper de stroom wordt: hier van tweehonderddrieëntwintig naar honderdeenendertig euro. Dat is een gesprek over waarde, niet over een korting.',
    `<div class="ey">Spoor 1 · energie</div><h1 style="font-size:32px">De prijs per<br><em>megawattuur</em></h1>
      <div style="margin-top:22px"><div class="n" style="font-size:58px;font-weight:800;line-height:1;color:#4be08a">€ ${D.mwh1}</div><div style="font-size:15px;color:#cdd6e3;margin-top:8px">per MWh met zon en slim sturen · nu € ${D.mwh0} (−${D.mwhPct} %)</div></div>
      ${regels('Een gesprek over waarde, niet over korting', 'Spot day-ahead en intraday, passief op de onbalans')}`,
    'raw-05-conclusie', [0.015, 0.095, 0.97, 0.085]);

  // 4 · Spoor laden
  metGsm('Spoor laden: € per 100 km', 'Voor de verkoper van laadoplossingen telt de kost per honderd kilometer, en de vraag of de aansluiting het aankan. De app rekent het uit per jaar en per type wagen: van acht euro naar drie euro vijftig per honderd kilometer, met de aansluiting en het laadvermogen die daarvoor nodig zijn.',
    `<div class="ey">Spoor 2 · laden</div><h1 style="font-size:32px">De kost per<br><em>100 kilometer</em></h1>
      <div style="display:flex;gap:12px;margin-top:22px"><div class="kaart" style="flex:1"><div style="font-size:12px;color:#9fb0c8;font-weight:600;letter-spacing:1px">ZONDER STURING</div><div class="n" style="font-size:28px;font-weight:800">€ ${D.km0}</div></div>
        <div class="kaart" style="flex:1;border-color:rgba(5,176,80,.6)"><div style="font-size:12px;color:#9fb0c8;font-weight:600;letter-spacing:1px">SLIM + EIGEN ZON</div><div class="n" style="font-size:28px;font-weight:800;color:#4be08a">€ ${D.km1}</div></div></div>
      ${regels(`Aansluiting jaar 4: ${D.aansl3} kVA`, `Laadpalen jaar 4: ${D.palen3} kW`)}`,
    'raw-04-laden', [0.0, 0.34, 1, 0.135]);

  // 5 · Het bezoek in vier stappen
  metGsm('Het bezoek', 'Het bezoek zelf duurt geen half uur. Je bevestigt de locatie, legt zon op het dak, vult het wagenpark per jaar in, en toont de conclusie op één scherm. Elk bezoek krijgt meteen een projectnummer.',
    `<div class="ey">Het bezoek</div><h1 style="font-size:32px">Vier stappen,<br>op je <em>smartphone</em></h1>${stappen('Locatie bevestigen → projectnummer', `Zon op het dak · ${D.kwp} kWp`, `Wagenpark per jaar · ${D.wagens0} → ${D.wagens3} wagens`, 'Conclusie op één scherm')}`,
    'raw-03-zon', [0.015, 0.79, 0.97, 0.07]);

  // 6 · Drie bewijzen
  L.push({ titel: 'Drie bewijzen', tekst: 'Wat de klant ziet, is altijd een van drie bewijzen, of een combinatie: stabiliteit op zijn aansluiting, een betere prijs per megawattuur, en goedkopere kilometers.',
    html: basis(`<div class="ey">Wat de klant ziet</div><h1 style="font-size:32px">Stabiliteit, betere <em>€ per MWh</em><br>en/of betere <em>km-kost</em></h1>${bewijzen()}
      <div style="font-size:12px;color:#8193ad;margin-top:16px">Demo · KMO-site in Kortrijk · cijfers uit Energie-Bezoek</div>`, { AB, breed: BW, css: '.pn{padding:40px 64px}' }) });

  // 7 · Factuur via de boekhouder
  L.push({ titel: 'De afrekening', tekst: 'Daarna één knop: de app vraagt de afrekening op bij de boekhouder van je klant, met het dossieradres in kopie. Geen voorschotfactuur, want we willen het echte verbruik en het toegangsvermogen kennen. Zodra de facturen binnen zijn, vragen we het mandaat voor de kwartierdata aan.',
    html: basis(`<div class="ey">De factuur</div><h1 style="font-size:32px">De afrekening,<br>via de <em>boekhouder</em></h1>
      ${stappen('Eén knop in de conclusie', 'dossier@energie-compas.eu in kopie', 'Echt verbruik en toegangsvermogen', 'Daarna het mandaat voor de kwartierdata')}`, { AB, breed: 600, los: gsmMail({ right: 140 }) }) });

  // 8 · Opvolgen vanuit de app
  metGsm('Opvolgen', 'Je volgt al je bezoeken op vanuit de app. Tik op het logo, zoek op nummer, naam of gemeente, en open het bezoek opnieuw, met dezelfde gegevens. Bij elke stap, de factuur, het mandaat of de analyse, krijg je een mail en een WhatsApp.',
    `<div class="ey">Opvolgen</div><h1 style="font-size:32px">Al je bezoeken,<br>in <em>één lijst</em></h1>${regels('Zoek op nummer, naam of gemeente', 'Open het bezoek opnieuw', 'Mail en WhatsApp bij elke statuswijziging')}
      <div style="font-size:12px;color:#8193ad;margin-top:16px">Projecten in beeld = demo</div>`,
    'raw-06-projecten', [0.015, 0.135, 0.97, 0.3]);

  // 9 · Wie doet wat
  L.push({ titel: 'Wie doet wat', tekst: 'Daarna neemt het team het over. Energie-Compas maakt de analyse en het ontwerp. ECS Power installeert en onderhoudt. EME bouwt het bord, met het eendraadschema. Voltmaster levert de sturing. En Elindus levert de stroom, met toegang tot de spotmarkt en de onbalans.',
    html: basis(`<div class="ey">Wie doet wat</div><h1 style="font-size:30px">Na het bezoek:<br><em>één team</em></h1>${team()}`, { AB, breed: 760, los: `<div style="position:absolute;right:70px;top:50%;transform:translateY(-50%);opacity:.9">${ecLogo(AB, 34)}</div>` }) });

  // 10 · Verantwoordelijkheid
  const blok = (k, kop, t) => `<div class="kaart" style="flex:1;padding:16px"><div style="display:flex;gap:10px;align-items:center">${EB.ic(k, 22, GROEN, 2)}<span style="font-size:15.5px;font-weight:700">${kop}</span></div><div style="font-size:13px;color:#cdd6e3;margin-top:8px;line-height:1.45">${t}</div></div>`;
  L.push({ titel: 'Implementatie en exploitatie', tekst: 'Zo is er één ontwerp, en één team dat er verantwoordelijk voor is, van de implementatie tot de exploitatie. Jij verkoopt. Wij ontwerpen, bouwen en exploiteren, en meten na zes en twaalf maanden of de besparing er is.',
    html: basis(`<div class="ey">Verantwoordelijkheid</div><h1 style="font-size:32px">Jij verkoopt.<br>Wij <em>ontwerpen, bouwen<br>en exploiteren</em>.</h1>
      <div style="display:flex;gap:12px;margin-top:22px">${blok('kompas', 'Ontwerp', 'Exact met factuur en kwartierprofiel.')}${blok('bouw', 'Implementatie', 'Bord, installatie en sturing uit één hand.')}${blok('sturing', 'Exploitatie', 'Sturing met SLA, controle na 6 en 12 maanden.')}</div>`, { AB, bg: 'kmo-transitie-3', pos: 'right center', breed: 700 }) });

  // 11 · Boodschap
  L.push({ titel: 'Boodschap', tekst: 'Twee verkopers, één app, één dossier: stabiele aansluitingen, goedkopere megawatturen en goedkopere kilometers, samen tot in de exploitatie.',
    html: basis(`<div style="margin:auto 0"><div class="lgr">${ecLogo(AB, 28)}</div>
      <div style="font-size:40px;font-weight:800;line-height:1.18">Twee verkopers.<br>Eén app.<br>Eén dossier.</div>
      <div style="margin-top:20px;font-size:21px;font-weight:700;color:${GROEN};line-height:1.35">Stabiel · goedkopere MWh ·<br>goedkopere kilometers</div></div>`, { AB, bg: 'w12-do', pos: 'left center', rechts: true }) });

  // 12 · Eindbeeld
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
