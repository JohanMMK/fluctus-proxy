'use strict';
// Uitlegvideo «Van bezoek naar ontwerp» (UITLEG.flows; ewb.js v1.8.0, Johan 01-12-2026) — vervangt «Van factuur naar groeipad»
// (Betere Lader / WhatsApp / mail). Nieuwe flow: smartphone-app Energie-Bezoek (locatie → projectnummer → zon → laden → conclusie)
// → afrekening via de boekhouder → Energie-Compas (groeipad Y1–Y4) → ontwerp met verantwoordelijkheid voor implementatie en
// exploitatie (ECS Power, EME, Voltmaster, Elindus). Bewijzen: stabiliteit en/of betere €/MWh en/of betere km-kost.
// Elk beeld = 1120×630 HTML + één stuk spreektekst (rol «docu»). Schermafbeeldingen + cijfers: zie uitleg-eb.js.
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
${o.css || ''}</style></head><body><div class="sl"></div>${o.los || ''}<div class="pn">${inhoud}</div>${o.merk === false ? '' : `<div class="merk">ENERGIE-COMPAS</div>`}<div class="band"></div></body></html>`;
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
const { D, gsm, gsmMail, meldingen, bewijzen, team, poweredBy, groeipad } = EB;

function beelden({ AB, qr }) {
  const L = [];
  const stap = (n, t) => `<div style="display:flex;gap:11px;align-items:flex-start"><span style="flex:none;width:26px;height:26px;border-radius:50%;background:${GROEN};display:flex;align-items:center;justify-content:center;font-weight:700;font-size:13px">${n}</span><span style="font-size:15px;line-height:1.35;padding-top:2px">${t}</span></div>`;
  const stappen = (...r) => `<div style="display:flex;flex-direction:column;gap:11px;margin-top:20px">${r.map((t, i) => stap(i + 1, t)).join('')}</div>`;
  const regel = t => `<div style="display:flex;gap:10px;align-items:center;font-size:15px;line-height:1.35">${ic('check', 18, GROEN, 2.4)}<span>${t}</span></div>`;
  const regels = (...r) => `<div style="display:flex;flex-direction:column;gap:10px;margin-top:20px">${r.map(regel).join('')}</div>`;
  const metGsm = (titel, tekst, inhoud, naam, mk, o = {}) => L.push({ titel, tekst, html: basis(inhoud, { AB, breed: 600, los: gsm(AB, naam, mk, { right: 130 }), ...o }) });

  // 1 · Aankondiging
  L.push({ titel: 'Aankondiging', tekst: 'In drie minuten zie je hoe je tijdens één bezoek, met je smartphone, van een adres naar een ontwerp gaat: zon op het dak, laden voor de wagens, en de cijfers die je klant overtuigen.',
    html: basis(`<div style="margin-top:auto;margin-bottom:auto">
      <div class="lgr">${ecLogo(AB, 30)}</div>
      <div class="ey">Uitleg · Energie-Bezoek</div>
      <h1>Van bezoek<br>naar <em>ontwerp</em></h1>
      <div class="sub">Eén bezoek, één smartphone: zon op het dak, laden voor de wagens, en de cijfers die overtuigen.</div>
      <div style="display:flex;gap:10px;margin-top:22px;flex-wrap:wrap"><span class="chip">Locatie</span><span class="chip">Zon</span><span class="chip">Laden</span><span class="chip">Conclusie</span></div></div>`, { AB, bg: 'b00-basis', pos: 'center' }) });

  // 2 · Locatie
  metGsm('Locatie', 'Je opent Energie-Bezoek op je smartphone. Zoek het adres, of druk op Hier. Breng de hele site in beeld, zet het vizier op het hoofdgebouw, en bevestig.',
    `<div class="ey">Stap 1 · locatie</div><h1 style="font-size:34px">Vizier op het<br><em>hoofdgebouw</em></h1>${stappen('Adres zoeken of «Hier»', 'Hele site in beeld', 'Vizier op het hoofdgebouw', 'Bevestig deze locatie')}`,
    'raw-01-locatie', [0.02, 0.752, 0.96, 0.055]);

  // 3 · Projectnummer
  metGsm('Projectnummer', 'Op dat moment krijgt het bezoek een projectnummer, links bovenaan. Alles wat je vanaf nu registreert, hoort bij dat project. Tik je op het logo, dan vind je al je projecten terug, en open je elk bezoek opnieuw.',
    `<div class="ey">Projectnummer</div><h1 style="font-size:34px">Elk bezoek<br>een <em>projectnummer</em></h1>${regels('Meteen na het bevestigen', 'Alle registraties in dat project', 'Tik op het logo: al je projecten')}
      <div class="kaart" style="margin-top:22px;display:inline-flex;gap:12px;align-items:center;align-self:flex-start"><span style="padding:5px 12px;border-radius:999px;background:#1f3a66;font-weight:700;font-size:15px;letter-spacing:.5px">${D.pid}</span><span style="font-size:13px;color:#b9c4d6">demo</span></div>`,
    'raw-02-project', [0.015, 0.008, 0.215, 0.03]);

  // 4 · Zon op het dak
  metGsm('Zon op het dak', `Met één tik legt de app panelen op elk dak van de site, uitgelijnd met de dakrand. Je ziet meteen het vermogen en de opbrengst per jaar, hier zevenhonderdzestig kilowattpiek. Mist er een dak, dan voeg je de zone zelf toe.`,
    `<div class="ey">Stap 2 · zon</div><h1 style="font-size:34px">Panelen op<br>elk <em>dak</em></h1>
      <div style="display:flex;gap:12px;margin-top:22px"><div class="kaart" style="flex:1"><div style="font-size:12px;color:#9fb0c8;font-weight:600;letter-spacing:1px">VERMOGEN</div><div class="n" style="font-size:30px;font-weight:800">${D.kwp} <span style="font-size:16px">kWp</span></div></div>
        <div class="kaart" style="flex:1"><div style="font-size:12px;color:#9fb0c8;font-weight:600;letter-spacing:1px">PRODUCTIE</div><div class="n" style="font-size:30px;font-weight:800">${D.mwh} <span style="font-size:16px">MWh</span></div></div></div>
      ${regels('Uitgelijnd met de dakrand', 'Zone vergeten? Zelf toevoegen')}`,
    'raw-03-zon', [0.015, 0.79, 0.97, 0.07]);

  // 5 · Laden: kost per km
  metGsm('Laden: kost per km', 'Dan het wagenpark: personenwagens, bestelwagens en vrachtwagens, voor dit jaar en de drie jaren daarna. Je ziet meteen de kost per honderd kilometer: van acht euro zonder sturing, naar drie euro vijftig met slim sturen en eigen zonnestroom.',
    `<div class="ey">Stap 3 · laden</div><h1 style="font-size:34px">Het wagenpark,<br><em>vier jaar</em> vooruit</h1>
      <div style="margin-top:24px;display:flex;flex-direction:column;gap:16px">
        <div><div style="font-size:14px;color:#cdd6e3;margin-bottom:6px">Zonder sturing</div><div style="display:flex;align-items:center;gap:14px"><div style="width:300px;height:30px;border-radius:0 6px 6px 0;background:#8a98ad"></div><span class="n" style="font-size:21px;font-weight:700">€ ${D.km0}</span></div></div>
        <div><div style="font-size:14px;color:#cdd6e3;margin-bottom:6px">Slim sturen + eigen zonnestroom</div><div style="display:flex;align-items:center;gap:14px"><div style="width:131px;height:30px;border-radius:0 6px 6px 0;background:${GROEN}"></div><span class="n" style="font-size:21px;font-weight:700;color:#4be08a">€ ${D.km1}</span></div></div>
        <div style="font-size:13px;color:#9fb0c8">per 100 km · jaar 1 · ${D.wagens0} wagens</div></div>`,
    'raw-04-laden', [0.0, 0.09, 1, 0.155]);

  // 6 · Aansluiting = energie, laadpalen = vermogen
  metGsm('Aansluiting en laadpalen', `En je ziet wat de site nodig heeft. De aansluiting levert de energie, de laadpalen het vermogen. Slim sturen ontwerpt daartussen, zo laag mogelijk: in jaar vier vijfendertig kVA, voor driehonderdtweeënvijftig kilowatt aan laadpalen.`,
    `<div class="ey">Aansluiting en laadpalen</div><h1 style="font-size:32px">Aansluiting = <em>energie</em><br>Laadpalen = <em>vermogen</em></h1>
      <div class="sub" style="max-width:470px">Slim sturen ontwerpt daartussen, zo laag mogelijk.</div>
      <div style="display:flex;gap:12px;margin-top:22px"><div class="kaart" style="flex:1"><div style="font-size:12px;color:#9fb0c8;font-weight:600;letter-spacing:1px">AANSLUITING · JAAR 4</div><div class="n" style="font-size:30px;font-weight:800">${D.aansl3} <span style="font-size:16px">kVA</span></div></div>
        <div class="kaart" style="flex:1"><div style="font-size:12px;color:#9fb0c8;font-weight:600;letter-spacing:1px">LAADPALEN · JAAR 4</div><div class="n" style="font-size:30px;font-weight:800">${D.palen3} <span style="font-size:16px">kW</span></div></div></div>`,
    'raw-04-laden', [0.0, 0.555, 1, 0.19]);

  // 7 · Conclusie
  metGsm('Conclusie', `De conclusie past op één scherm, om samen met je klant te bekijken. De stroom zakt van tweehonderddrieëntwintig naar honderdeenendertig euro per megawattuur. Wijs je alle besparing toe aan de wagens, dan kost een kilometer zelfs minder dan niets. Het rendement is tweeëntwintig procent per jaar, en de investering is terugverdiend in vijf en een half jaar.`,
    `<div class="ey">Stap 4 · conclusie</div><h1 style="font-size:34px">Eén scherm,<br><em>vier cijfers</em></h1>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-top:22px">
        <div class="kaart"><div style="font-size:12px;color:#9fb0c8;font-weight:600">STROOM</div><div class="n" style="font-size:24px;font-weight:800">€ ${D.mwh1}<span style="font-size:13px"> /MWh</span></div><div style="font-size:12px;color:#4be08a">nu € ${D.mwh0} · −${D.mwhPct} %</div></div>
        <div class="kaart"><div style="font-size:12px;color:#9fb0c8;font-weight:600">LADEN</div><div class="n" style="font-size:24px;font-weight:800">− € ${D.kmNeg}<span style="font-size:13px"> /100 km</span></div><div style="font-size:12px;color:#4be08a">alle besparing naar de km · CREG € ${D.creg}</div></div>
        <div class="kaart"><div style="font-size:12px;color:#9fb0c8;font-weight:600">RENDEMENT</div><div class="n" style="font-size:24px;font-weight:800">${D.rend} %<span style="font-size:13px"> /jaar</span></div></div>
        <div class="kaart"><div style="font-size:12px;color:#9fb0c8;font-weight:600">TERUGVERDIEND</div><div class="n" style="font-size:24px;font-weight:800">${D.tvt}<span style="font-size:13px"> jaar</span></div></div></div>`,
    'raw-05-conclusie', [0.015, 0.095, 0.97, 0.365]);

  // 8 · Drie bewijzen
  L.push({ titel: 'Drie bewijzen', tekst: 'Zo toont elk bezoek minstens één van drie dingen. Stabiliteit: de aansluiting kan de groei aan. Een betere prijs per megawattuur. Of goedkopere kilometers. Vaak alle drie tegelijk.',
    html: basis(`<div class="ey">Wat het bezoek bewijst</div><h1 style="font-size:32px">Stabiliteit, betere <em>€ per MWh</em><br>en/of betere <em>km-kost</em></h1>${bewijzen()}
      <div style="font-size:12px;color:#8193ad;margin-top:16px">Demo · KMO-site in Kortrijk · cijfers uit Energie-Bezoek</div>`, { AB, breed: BW, css: '.pn{padding:40px 64px}' }) });

  // 9 · Afrekening via de boekhouder
  L.push({ titel: 'Afrekening via de boekhouder', tekst: 'Om het hard te maken is er een afrekening nodig, geen voorschotfactuur. Met één knop opent een mail naar de boekhouder van je klant, met het dossieradres in kopie en het projectnummer in het onderwerp. Antwoordt de boekhouder, dan staan de facturen vanzelf in het dossier.',
    html: basis(`<div class="ey">De factuur</div><h1 style="font-size:32px">Eén knop:<br>mail naar de <em>boekhouder</em></h1>
      ${stappen('Afrekening, geen voorschotfactuur', 'dossier@energie-compas.eu in kopie', `Projectnummer in het onderwerp`, 'Antwoord met PDF → facturen in het dossier')}`, { AB, breed: 600, los: gsmMail({ right: 140 }) }) });

  // 10 · Opvolging adviseur
  L.push({ titel: 'Jij blijft op de hoogte', tekst: 'Jij blijft op de hoogte. Je krijgt een mail en een kort WhatsApp-bericht met alles wat je registreerde, en een link om het bezoek opnieuw te openen. Verandert de factuur of het mandaat van status, dan hoor je het meteen.',
    html: basis(`<div class="ey">Opvolging</div><h1 style="font-size:32px">Mail en <em>WhatsApp</em><br>bij elke stap</h1>
      ${regels('Alle registraties, jaar 1 tot 4', 'Link: bezoek opnieuw openen', 'Factuur en mandaat: elke statuswijziging', 'Bevestiging als de analyse klaar is')}`, { AB, breed: 560, los: meldingen() }) });

  // 11 · Energie-Compas: groeipad
  L.push({ titel: 'Energie-Compas: groeipad', tekst: 'In Energie-Compas staat het project dan klaar: jaar één, en als het wagenpark groeit, jaar twee tot vier. Met het mandaat voor de kwartierdata wordt het ontwerp exact.',
    html: basis(`<div class="lgr">${ecLogo(AB, 26)}</div><div class="ey">Het dossier</div><h1 style="font-size:32px">Klaar in <em>Energie-Compas</em></h1>${groeipad()}
      <div class="sub" style="margin-top:22px">Eén project per jaar · zon, laadpalen en wagens overgenomen · exact met het mandaat</div>`, { AB, bg: 'w11-di', pos: 'left center', rechts: true }) });

  // 12 · Verantwoordelijkheid: implementatie en exploitatie
  L.push({ titel: 'Implementatie en exploitatie', tekst: 'Dan volgt een ontwerp waarvoor wij de verantwoordelijkheid nemen, van de implementatie tot de exploitatie. ECS Power installeert. EME bouwt het bord. Voltmaster stuurt. En Elindus levert de stroom, met toegang tot de spotmarkt en de onbalans.',
    html: basis(`<div class="ey">Eén ontwerp, één team</div><h1 style="font-size:30px">Verantwoordelijk tot in<br>de <em>exploitatie</em></h1>${team()}`, { AB, bg: 'kmo-transitie-3', pos: 'right center', breed: 640 }) });

  // 13 · Boodschap
  L.push({ titel: 'Boodschap', tekst: 'Eén bezoek, één smartphone, en een ontwerp dat werkt: van de eerste kilowattuur tot de laatste kilometer.',
    html: basis(`<div style="margin:auto 0"><div class="lgr">${ecLogo(AB, 28)}</div>
      <div style="font-size:40px;font-weight:800;line-height:1.18">Eén bezoek.<br>Eén smartphone.<br>Een ontwerp dat werkt.</div>
      <div style="margin-top:20px;font-size:22px;font-weight:700;color:${GROEN}">Van de eerste kWh tot de laatste kilometer.</div></div>`, { AB, bg: 'w12-do', pos: 'left center', rechts: true }) });

  // 14 · Eindbeeld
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
