'use strict';
// Uitlegvideo «De Lead Generator» (ewb.js v1.7.0; v1.8.0 01-12: flow loopt verder via Energie-Bezoek op de smartphone naar Energie-Compas,
//   met verantwoordelijkheid voor implementatie en exploitatie — scènes «Het bezoek» en «Naar Energie-Compas», nieuwe boodschap) — alle functies van de Lead Generator, met schermafbeeldingen van de live app.
// Zelfde stijl als uitleg-partners.js / uitleg-flows.js: 1120×630 HTML-beeld + één stuk spreektekst (rol «docu»).
// Schermafbeeldingen: fluctus-web public/ec-img/uitleg-leadgen/*.jpg (genomen 28-11-2026, Roeselare; telefoonnummers,
// e-mailadressen en namen van adviseurs gemaskeerd). Ze staan in een browserkader rechts; tekst links.
// Adressen en telefoonnummers staan enkel in beeld en worden niet uitgesproken.

const { BW, BH } = require('./uitleg-flows.js');
const EB = require('./uitleg-eb.js');   // v1.8.0: Energie-Bezoek (smartphone) → Energie-Compas
const GROEN = '#05B050', NAVY = '#101a30';
const esc = s => String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');

function basis(inhoud, o = {}) {
  const AB = o.AB;
  const bg = o.bg ? `url('${AB}/ec-img/campagne/${o.bg}.jpg') ${o.pos || 'center'}/cover no-repeat` : `radial-gradient(ellipse at 30% 40%,#22345c 0%,#14203a 70%)`;
  const sluier = o.bg ? `linear-gradient(90deg,${NAVY} 0%,${NAVY} 50%,rgba(16,26,48,.86) 60%,rgba(16,26,48,.25) 80%,rgba(16,26,48,.15) 100%)` : 'none';
  return `<!doctype html><html><head><meta charset="utf-8"><link href="https://fonts.googleapis.com/css2?family=Poppins:wght@400;500;600;700;800&display=swap" rel="stylesheet">
<style>*{margin:0;padding:0;box-sizing:border-box}
body{width:${BW}px;height:${BH}px;overflow:hidden;font-family:Poppins,Arial,sans-serif;color:#fff;background:${bg};position:relative}
.sl{position:absolute;inset:0;background:${sluier}}
.pn{position:absolute;top:0;bottom:0;left:0;width:${o.breed || 420}px;padding:36px 26px 34px 50px;display:flex;flex-direction:column;justify-content:center}
.lg{height:26px;display:block}
.ey{display:flex;align-items:center;gap:10px;color:${GROEN};font-weight:600;letter-spacing:2.5px;text-transform:uppercase;font-size:12.5px;margin-bottom:12px}
.ey:before{content:'';width:3px;height:16px;background:${GROEN};display:block}
h1{font-size:30px;line-height:1.15;font-weight:700;letter-spacing:-.3px}
h1 em{font-style:normal;color:${GROEN}}
.sub{font-size:15px;color:#b9c4d6;line-height:1.5;margin-top:12px}
.band{position:absolute;left:0;right:0;bottom:0;height:6px;background:${GROEN}}
.merk{position:absolute;left:50px;bottom:20px;font-size:11px;font-weight:700;letter-spacing:1.5px;color:#9fb0c8}
.kaart{background:rgba(255,255,255,.06);border:1px solid rgba(255,255,255,.13);border-radius:14px;padding:14px 16px}
.chip{display:inline-flex;align-items:center;gap:8px;padding:6px 13px;border-radius:999px;background:rgba(5,176,80,.14);border:1px solid rgba(5,176,80,.55);color:#dff7e8;font-size:13px;font-weight:600}
.n{font-variant-numeric:tabular-nums}
.wm{font-weight:700;font-size:15px;letter-spacing:.3px;color:#fff}
.br{position:absolute;right:34px;top:50%;transform:translateY(-50%);background:#fff;border-radius:12px;overflow:hidden;box-shadow:0 22px 60px rgba(0,0,0,.55),0 0 0 1px rgba(255,255,255,.18)}
.br .bk{height:30px;background:#e8ecf2;display:flex;align-items:center;gap:7px;padding:0 12px}
.br .bk i{width:10px;height:10px;border-radius:50%;display:block}
.br .url{flex:1;margin-left:10px;height:19px;border-radius:6px;background:#fff;color:#5b6b85;font-size:11px;line-height:19px;padding:0 10px;font-family:Arial,sans-serif;white-space:nowrap;overflow:hidden}
.br img{display:block}
.mk{position:absolute;border:3px solid ${GROEN};border-radius:9px;box-shadow:0 0 0 9999px rgba(1,4,9,.32),0 0 20px rgba(5,176,80,.7)}
${o.css || ''}</style></head><body><div class="sl"></div>${o.los || ''}<div class="pn">${inhoud}</div>${o.merk === false ? '' : `<div class="merk">ENERGIE-COMPAS · LEAD GENERATOR</div>`}<div class="band"></div></body></html>`;
}
const ecLogo = (AB, h = 26) => `<img class="lg" style="height:${h}px" src="${AB}/apps/ec-logo-dark.png">`;

// browserkader met schermafbeelding; w/h = pixelmaat van de uitsnede; mk = [x,y,b,h] in fracties (markering)
function scherm(AB, naam, w, h, url, mk, maxW = 650, maxH = 560) {
  const s = Math.min(maxW / w, (maxH - 30) / h), W = Math.round(w * s), H = Math.round(h * s);
  const m = mk ? `<div class="mk" style="left:${Math.round(mk[0] * W) - 4}px;top:${30 + Math.round(mk[1] * H) - 4}px;width:${Math.round(mk[2] * W) + 8}px;height:${Math.round(mk[3] * H) + 8}px"></div>` : '';
  return `<div class="br" style="width:${W}px"><div class="bk"><i style="background:#ff5f57"></i><i style="background:#febc2e"></i><i style="background:#28c840"></i><div class="url">${esc(url)}</div></div>
    <img src="${AB}/ec-img/uitleg-leadgen/${naam}.jpg" style="width:${W}px;height:${H}px">${m}</div>`;
}
const IC = {
  check: '<path d="M5 12l5 5 9-10"/>',
  tel: '<path d="M5 4h4l2 5-2.5 1.5a11 11 0 0 0 5 5L15 13l5 2v4a2 2 0 0 1-2 2A16 16 0 0 1 3 6a2 2 0 0 1 2-2"/>',
  kaart: '<path d="M9 4L3 6v14l6-2 6 2 6-2V4l-6 2z"/><path d="M9 4v14M15 6v14"/>',
  zon: '<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/>',
  klok: '<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>',
  slot: '<rect x="5" y="11" width="14" height="10" rx="2"/><path d="M8 11V7a4 4 0 0 1 8 0v4"/>',
  data: '<path d="M4 19V9M10 19V5M16 19v-7M22 19H2"/>',
  pijl: '<path d="M5 12h14M13 6l6 6-6 6"/>'
};
const ic = (k, s = 22, kl = '#fff', w = 1.8) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="${kl}" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round">${IC[k]}</svg>`;
const regel = (k, t, kl = GROEN) => `<div style="display:flex;gap:10px;align-items:center;font-size:14.5px;line-height:1.35">${ic(k, 18, kl, 2.2)}<span>${t}</span></div>`;
const regels = (...r) => `<div style="display:flex;flex-direction:column;gap:9px;margin-top:18px">${r.join('')}</div>`;
const U_PLAN = 'app.energie-compas.eu/apps/gemeenteplan', U_KAART = 'app.energie-compas.eu/apps/gemeentekaart · Roeselare';

function beelden({ AB, qr, neutraal }) {   // v1.16.0: neutraal = zonder partnernamen (versie voor externe partners/verkopers)
  const L = [];
  const sc = (titel, tekst, ey, h1, inhoud, sch) => L.push({ titel, tekst, html: basis(`<div class="ey">${ey}</div><h1>${h1}</h1>${inhoud}`, { AB, los: sch }) });

  // 1 · Aankondiging
  L.push({ titel: 'Aankondiging', tekst: 'In drie minuten zie je hoe je met de Lead Generator van Energie-Compas bedrijven vindt met een grote parking en een middenspanningscabine, hoe je ze verrijkt met een telefoonnummer en het zonnepotentieel van hun dak, en hoe je ze opvolgt tot een bezoek met Energie-Bezoek, en een ontwerp in Energie-Compas.',
    html: basis(`<div style="margin:auto 0">
      <div style="margin-bottom:20px">${ecLogo(AB, 30)}</div>
      <div class="ey">Uitleg · voor adviseurs en belsters</div>
      <h1 style="font-size:44px">De <em>Lead</em><br><em>Generator</em></h1>
      <div class="sub" style="max-width:470px">Van bedrijfsparking naar ontwerp: vinden, verrijken, bellen, bezoeken.</div>
      <div style="display:flex;gap:10px;margin-top:22px;flex-wrap:wrap"><span class="chip">Vinden</span><span class="chip">Verrijken</span><span class="chip">Bellen</span><span class="chip">Bezoeken</span></div></div>`, { AB, bg: 'b00-basis', breed: 600 }) });

  // 2 · Start: België
  sc('Start: kies een gemeente', 'Je start op de kaart van België. Elke gemeente kleurt volgens het aantal bedrijfsparkings. Typ een gemeente of een adres, of klik op de kaart, en de kaart van die gemeente opent in een nieuw tabblad.',
    'Start', 'Kies een gemeente<br>of een <em>adres</em>',
    regels(regel('kaart', 'Kleur = aantal bedrijfsparkings'), regel('check', 'Zoek op gemeente of adres'), regel('pijl', 'Gemeentekaart in een nieuw tabblad')),
    scherm(AB, '01-start', 1110, 812, U_PLAN, [0.01, 0.15, 0.62, 0.05]));

  // 3 · Gemeentekaart
  sc('De gemeentekaart', 'Op de gemeentekaart zie je alle bedrijfsparkings met het geschatte aantal plaatsen, de middenspanningscabines met hun restcapaciteit, en de bestaande laadpalen. Links staat de lijst, van groot naar klein, met filters op grootte, op de rand rond de gemeente, en op parkings die nog geen laadpalen hebben.',
    'De gemeentekaart', 'Parkings, cabines<br>en <em>laadpalen</em>',
    regels(regel('check', 'Parking: geschatte plaatsen'), regel('check', 'MS-cabine: restcapaciteit'), regel('check', 'Bestaande laadpalen AC en DC'), regel('check', 'Lijst met filters')),
    scherm(AB, '02-kaart', 1470, 800, U_KAART, [0, 0.07, 0.225, 0.93]));

  // 4 · Adres: wat is hier?
  sc('Wat is hier?', 'Zoek je een bepaald adres? Dan toont de kaart wat er binnen driehonderd meter ligt: de parkings, de dichtste cabine met haar restcapaciteit voor afname en injectie, en de laadpalen in de buurt.',
    'Adres zoeken', 'Wat ligt er<br><em>binnen 300 m</em>?',
    regels(regel('check', 'Parkings met afstand'), regel('check', 'Dichtste cabine: afname en injectie'), regel('check', 'Laadpalen in de buurt')),
    scherm(AB, '08-adres', 970, 568, U_KAART, [0.395, 0.07, 0.4, 0.6]));

  // 5 · Fiche links
  sc('De fiche', 'Klik op een parking, en de fiche verschijnt links. De kaart zoomt in op de luchtfoto, met een ring rond de plek. Je ziet meteen hoe groot de parking is, hoe ver de cabine ligt, en of er al laadpalen staan. Met de knop bovenaan ga je terug naar de lijst van de gemeente.',
    'De fiche', 'Alles over de plek,<br><em>links naast de kaart</em>',
    regels(regel('check', 'Luchtfoto, ingezoomd'), regel('check', 'Cabine en laadpalen'), regel('check', 'Sluiten: terug naar de lijst')),
    scherm(AB, '06-fiche', 1000, 548, U_KAART, [0, 0.13, 0.335, 0.87]));

  // 6 · Verrijken
  sc('Verrijken', 'Met Verrijken zoekt Google het bedrijf op die plek: de naam, het telefoonnummer en de website. Tegelijk schat Google Solar hoeveel kilowattpiek er op het dak past, met het aantal panelen en de opbrengst per jaar. Koos Google het verkeerde bedrijf, dan zoek je opnieuw met de juiste naam.',
    'Verrijken', 'Telefoon, website<br>en <em>zon op het dak</em>',
    regels(regel('tel', 'Bedrijf, telefoon, website'), regel('zon', 'kWp, panelen en kWh per jaar'), regel('check', 'Verkeerd bedrijf? Opnieuw zoeken')),
    scherm(AB, '05-verrijkt', 1000, 648, U_KAART, [0.01, 0.48, 0.32, 0.43]));

  // 7 · Eigen locatie
  sc('Eigen locatie', 'Staat het gebouw niet in de lijst? Klik dan op de luchtfoto of op een middenspanningscabine, en bekijk die plek als eigen locatie. Ook die kun je verrijken en in de bellijst zetten.',
    'Eigen locatie', 'Elk gebouw,<br>elke <em>cabine</em>',
    regels(regel('kaart', 'Klik op de luchtfoto of een cabine'), regel('check', 'Adres, cabine, laadpalen'), regel('tel', 'Verrijken en in de bellijst')),
    scherm(AB, '07-eigen-plek', 920, 500, U_KAART, [0.445, 0.18, 0.3, 0.23]));

  // 8 · Bellijst
  sc('De bellijst', 'Elke verrijking komt in de bellijst. Filter op naam, periode, belstatus of minimum kilowattpiek, voor deze gemeente of voor alle gemeenten, en toon de leads op de kaart, met een kleur per belstatus. Wat al verrijkt is, wordt nooit een tweede keer betaald.',
    'De bellijst', 'Al je verrijkte leads,<br><em>klaar om te bellen</em>',
    regels(regel('check', 'Filters: naam, periode, status, kWp'), regel('kaart', 'Op de kaart, kleur per status'), regel('check', 'Nooit dubbel betalen')),
    scherm(AB, '03-bellijst', 842, 700, U_KAART.replace(' · Roeselare', ' · bellijst'), [0.505, 0.0, 0.495, 0.93]));

  // 9 · CRM
  sc('Opvolgen per lead', 'Per lead hou je het gesprek bij: de belstatus, de contactpersoon, de volgende actie met een datum, en een logboek met notities per dag. Met de knop Bevestigd leg je het telefoonnummer en je eigen schatting in kilowattpiek blijvend vast.',
    'Opvolgen', 'Status, volgende actie<br>en <em>logboek</em>',
    regels(regel('check', 'Belstatus en contactpersoon'), regel('klok', 'Volgende actie + gepland op'), regel('data', 'Logboek per datum'), regel('check', 'Bevestigd: telefoon en kWp blijven')),
    scherm(AB, '04-crm', 782, 600, U_KAART.replace(' · Roeselare', ' · bellijst'), [0.48, 0.0, 0.52, 0.95]));

  // 9b · v1.8.0 Het bezoek: Energie-Bezoek op de smartphone
  L.push({ titel: 'Het bezoek', tekst: 'Staat de afspraak vast? Dan open je ter plaatse Energie-Bezoek op je smartphone. Bevestig de locatie, en het bezoek krijgt een projectnummer. Zon op het dak, het wagenpark per jaar en de conclusie volgen in enkele minuten.',
    html: basis(`<div class="ey">Het bezoek</div><h1>Energie-Bezoek<br>op je <em>smartphone</em></h1>
      ${regels(regel('kaart', 'Locatie bevestigen → projectnummer'), regel('zon', 'Zon op het dak'), regel('check', 'Wagenpark per jaar'), regel('data', 'Conclusie op één scherm'))}`, { AB, breed: 520, los: EB.gsm(AB, 'raw-02-project', [0.015, 0.008, 0.215, 0.03], { right: 150 }) }) });

  // 9c · v1.8.0 Naar Energie-Compas
  L.push({ titel: 'Naar Energie-Compas', tekst: 'De conclusie toont wat je klant wint: stabiliteit op zijn aansluiting, een betere prijs per megawattuur, of goedkopere kilometers. Met één knop vraag je de afrekening op bij de boekhouder, en staat het dossier klaar in Energie-Compas, ' + (neutraal ? 'voor het ontwerp, de uitvoering en de exploitatie.' : 'voor een ontwerp dat ECS Power, EME, Voltmaster en Elindus uitvoeren en mee exploiteren.'),
    html: basis(`<div class="ey">Naar Energie-Compas</div><h1>Stabiliteit, <em>€ per MWh</em><br>en/of <em>km-kost</em></h1>
      ${regels(regel('check', `€ ${EB.D.mwh0} → € ${EB.D.mwh1} per MWh`), regel('check', `€ ${EB.D.km0} → € ${EB.D.km1} per 100 km`), regel('tel', 'Afrekening via de boekhouder'), regel('pijl', 'Ontwerp, implementatie en exploitatie'))}
      ${neutraal ? '' : '<div style="font-size:12px;color:#9fb0c8;margin-top:16px;line-height:1.5">ECS Power · EME · Voltmaster · Elindus</div>'}`, { AB, breed: 520, los: EB.gsm(AB, 'raw-05-conclusie', [0.015, 0.095, 0.97, 0.43], { right: 150 }) }) });

  // 10 · Spelregels Google-gegevens (infografiek)
  const blok = (k, kop, t, kl) => `<div class="kaart" style="flex:1;border-color:${kl};padding:16px"><div style="display:flex;gap:10px;align-items:center">${ic(k, 22, kl, 2)}<span style="font-size:15.5px;font-weight:700">${kop}</span></div><div style="font-size:13px;color:#cdd6e3;margin-top:8px;line-height:1.45">${t}</div></div>`;
  L.push({ titel: 'Spelregels', tekst: 'De gegevens van Google blijven hoogstens dertig dagen zichtbaar. Wat de klant bevestigt en wat je zelf noteert, blijft wel. Daarom exporteert de bellijst standaard enkel je eigen gegevens, en de gegevens van Google alleen als tijdelijke werklijst.',
    html: basis(`<div class="ey">Spelregels</div><h1 style="font-size:32px">Google tijdelijk,<br><em>je eigen gegevens blijvend</em></h1>
      <div style="display:flex;gap:12px;margin-top:24px">
        ${blok('klok', 'Google · max. 30 dagen', 'Naam, telefoon, website en zonpotentieel. Daarna vernieuwen.', '#5b9bd5')}
        ${blok('slot', 'Eigen gegevens · blijvend', 'Bevestigd nummer, eigen kWp, status, notities en logboek.', GROEN)}
        ${blok('data', 'Export CSV', 'Standaard eigen gegevens. Google enkel als tijdelijke werklijst.', 'rgba(255,255,255,.4)')}</div>`, { AB, breed: BW, css: '.pn{padding:40px 70px}' }) });

  // 11 · (v1.8.0) scène «Opvolging adviseurs» weggelaten: publiek = verkopers; leadgen-log blijft voor managers

  // 12 · Doelgroeplagen
  sc('Doelgroeplagen', 'Daarbovenop zijn er doelgroeplagen voor heel België: sportclubs met een parking die ook de buurt gebruikt, zorginstellingen, scholen en de opdrachtencentrale. Zo vind je ook concessieleads voor publieke laadpleinen.',
    'Doelgroeplagen', 'Sportclubs, zorg,<br>scholen en <em>OC</em>',
    regels(regel('check', 'Sportclubs en dubbelgebruik'), regel('check', 'Zorginstellingen en scholen'), regel('check', 'Opdrachtencentrale'), regel('pijl', 'Concessieleads voor laadpleinen')),
    scherm(AB, '10-sport', 1110, 610, U_PLAN, [0.02, 0.28, 0.23, 0.67]));

  // 13 · Boodschap
  L.push({ titel: 'Boodschap', tekst: 'Van parking tot ontwerp: vinden, verrijken en bellen in de Lead Generator, het bezoek met je smartphone, en het ontwerp in Energie-Compas.',
    html: basis(`<div style="margin:auto 0"><div style="margin-bottom:20px">${ecLogo(AB, 28)}</div>
      <div style="font-size:40px;font-weight:800;line-height:1.18">Van parking<br>tot ontwerp.</div>
      <div style="margin-top:18px;font-size:24px;font-weight:700;color:${GROEN};line-height:1.3">Vinden · verrijken ·<br>bellen · bezoeken</div>
      <div style="margin-top:18px;font-size:19px;color:#dfe6f0">Met Energie-Bezoek naar Energie-Compas.</div></div>`, { AB, bg: 'kmo-transitie-3', pos: 'right center', breed: 600 }) });

  // 14 · Eindbeeld
  L.push({ titel: 'Slot', eind: true, tekst: 'Probeer het zelf. Start met een demo.',
    html: basis(`<div style="display:flex;height:100%;align-items:center;justify-content:space-between;gap:40px">
      <div><div style="margin-bottom:20px">${ecLogo(AB, 30)}</div>
        <div class="ey">Probeer het zelf</div><div style="font-size:56px;font-weight:800;line-height:1.05">Start met<br>een <span style="color:${GROEN}">demo</span></div>
        <div style="font-size:17px;color:#cdd6e3;margin-top:18px;line-height:1.5">Stuur <b style="color:#fff">demo</b> via WhatsApp naar<br><span class="n" style="font-size:24px;font-weight:700;color:#fff">+32 483 62 79 58</span></div>
</div>
      <div style="text-align:center"><div style="background:#fff;border-radius:16px;padding:14px;width:236px;height:236px"><img src="${qr}" style="width:208px;height:208px;display:block"></div><div style="font-size:13px;color:#b9c4d6;margin-top:10px">Scan · WhatsApp demo</div></div></div>
      <div style="position:absolute;left:54px;bottom:22px;font-size:11px;color:#8193ad;letter-spacing:.5px">Stem gegenereerd met AI · Fluctus.net CVSO</div>`, { AB, breed: BW, merk: false, css: '.pn{padding:40px 90px 50px 90px}' }) });
  return L;
}
module.exports = { beelden, BW, BH };
