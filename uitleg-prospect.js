'use strict';
// Uitlegvideo «Van locatie tot afspraak» (ewb.js v1.15.0, Johan 08-12) — handleiding Lead Generator 1.24:
//   locatie met MS-cabine · Street View in de tooltip · luchtfoto + bestaande PV · verrijken · bedrijven in de buurt met KBO op adres ·
//   prospect (web + KBO, projectnummer) · telefoon en bellen · rechtspersoon kiezen · op de site · wat we bouwen ·
//   gesprek + volgende actie voor Jan (ECS Power): op bezoek gaan.
// Zelfde stijl als uitleg-leadgen.js: 1120×630 HTML-beeld, browserkader rechts met schermafbeelding, tekst links, rol «docu».
// Schermafbeeldingen: fluctus-web public/ec-img/uitleg-prospect/*.jpg (genomen 08-12-2026, Veurne, Industriegebied II;
// telefoonnummers gemaskeerd, e-mail van de gebruiker weg). Nummers en adressen staan enkel in beeld en worden niet uitgesproken.

const { BW, BH } = require('./uitleg-flows.js');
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
.pn{position:absolute;top:0;bottom:0;left:0;width:${o.breed || 400}px;padding:36px 24px 34px 48px;display:flex;flex-direction:column;justify-content:center}
.lg{height:26px;display:block}
.ey{display:flex;align-items:center;gap:10px;color:${GROEN};font-weight:600;letter-spacing:2.5px;text-transform:uppercase;font-size:12.5px;margin-bottom:12px}
.ey:before{content:'';width:3px;height:16px;background:${GROEN};display:block}
h1{font-size:29px;line-height:1.15;font-weight:700;letter-spacing:-.3px}
h1 em{font-style:normal;color:${GROEN}}
.sub{font-size:15px;color:#b9c4d6;line-height:1.5;margin-top:12px}
.band{position:absolute;left:0;right:0;bottom:0;height:6px;background:${GROEN}}
.merk{position:absolute;left:48px;bottom:20px;font-size:11px;font-weight:700;letter-spacing:1.5px;color:#9fb0c8}
.chip{display:inline-flex;align-items:center;gap:8px;padding:6px 13px;border-radius:999px;background:rgba(5,176,80,.14);border:1px solid rgba(5,176,80,.55);color:#dff7e8;font-size:13px;font-weight:600}
.stap{display:inline-flex;align-items:center;justify-content:center;width:26px;height:26px;border-radius:50%;background:${GROEN};color:#fff;font-weight:700;font-size:14px;margin-right:8px;vertical-align:2px}
.br{position:absolute;right:30px;top:50%;transform:translateY(-50%);background:#fff;border-radius:12px;overflow:hidden;box-shadow:0 22px 60px rgba(0,0,0,.55),0 0 0 1px rgba(255,255,255,.18)}
.br .bk{height:30px;background:#e8ecf2;display:flex;align-items:center;gap:7px;padding:0 12px}
.br .bk i{width:10px;height:10px;border-radius:50%;display:block}
.br .url{flex:1;margin-left:10px;height:19px;border-radius:6px;background:#fff;color:#5b6b85;font-size:11px;line-height:19px;padding:0 10px;font-family:Arial,sans-serif;white-space:nowrap;overflow:hidden}
.br img{display:block}
.mk{position:absolute;border:3px solid ${GROEN};border-radius:9px;box-shadow:0 0 0 9999px rgba(1,4,9,.30),0 0 20px rgba(5,176,80,.7)}
${o.css || ''}</style></head><body><div class="sl"></div>${o.los || ''}<div class="pn">${inhoud}</div>${o.merk === false ? '' : `<div class="merk">ENERGIE-COMPAS · LEAD GENERATOR</div>`}<div class="band"></div></body></html>`;
}
const ecLogo = (AB, h = 26) => `<img class="lg" style="height:${h}px" src="${AB}/apps/ec-logo-dark.png">`;

// browserkader met schermafbeelding (w×h = pixelmaat van de uitsnede); mk = [x, y, b, h] in fracties = groene markering
function scherm(AB, naam, w, h, mk, maxW = 680, maxH = 575) {
  const s = Math.min(maxW / w, (maxH - 30) / h), W = Math.round(w * s), H = Math.round(h * s);
  const m = mk ? `<div class="mk" style="left:${Math.round(mk[0] * W) - 4}px;top:${30 + Math.round(mk[1] * H) - 4}px;width:${Math.round(mk[2] * W) + 8}px;height:${Math.round(mk[3] * H) + 8}px"></div>` : '';
  return `<div class="br" style="width:${W}px"><div class="bk"><i style="background:#ff5f57"></i><i style="background:#febc2e"></i><i style="background:#28c840"></i><div class="url">${esc('energie-compas.eu/apps/gemeentekaart · Veurne')}</div></div>
    <img src="${AB}/ec-img/uitleg-prospect/${naam}.jpg" style="width:${W}px;height:${H}px">${m}</div>`;
}
const IC = {
  check: '<path d="M5 12l5 5 9-10"/>',
  tel: '<path d="M5 4h4l2 5-2.5 1.5a11 11 0 0 0 5 5L15 13l5 2v4a2 2 0 0 1-2 2A16 16 0 0 1 3 6a2 2 0 0 1 2-2"/>',
  kaart: '<path d="M9 4L3 6v14l6-2 6 2 6-2V4l-6 2z"/><path d="M9 4v14M15 6v14"/>',
  zon: '<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/>',
  oog: '<path d="M2 12s4-7 10-7 10 7 10 7-4 7-10 7S2 12 2 12z"/><circle cx="12" cy="12" r="3"/>',
  klok: '<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>',
  gebouw: '<path d="M4 21V5l8-2v18M12 9h8v12M7 8h2M7 12h2M7 16h2M15 13h2M15 17h2M2 21h20"/>',
  pijl: '<path d="M5 12h14M13 6l6 6-6 6"/>',
  bliksem: '<path d="M13 2L4 14h7l-1 8 9-12h-7z"/>'
};
const ic = (k, s = 22, kl = '#fff', w = 1.8) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="${kl}" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round">${IC[k]}</svg>`;
const regel = (k, t, kl = GROEN) => `<div style="display:flex;gap:10px;align-items:center;font-size:14px;line-height:1.35">${ic(k, 18, kl, 2.2)}<span>${t}</span></div>`;
const regels = (...r) => `<div style="display:flex;flex-direction:column;gap:9px;margin-top:18px">${r.join('')}</div>`;

const D = { // pixelmaten van de uitsneden (ec-img/uitleg-prospect)
  '01-kaart': [1512, 767], '02-cabine-sv': [899, 586], '03-luchtfoto-pv': [1171, 713], '04-verrijk': [900, 713], '05-buurt': [1040, 713],
  '06-kies': [900, 713], '07-prospect': [900, 713], '08-kbo': [900, 713], '09-site': [900, 713], '10-bouw': [900, 713], '11-gesprek': [900, 713]
};

function beelden({ AB, qr, link }) {
  const L = [];
  const sc = (titel, tekst, ey, h1, inhoud, naam, mk) => L.push({ titel, tekst, html: basis(`<div class="ey">${ey}</div><h1>${h1}</h1>${inhoud}`, { AB, los: scherm(AB, naam, D[naam][0], D[naam][1], mk) }) });

  // 1 · Aankondiging
  L.push({ titel: 'Aankondiging', tekst: 'In drie minuten zie je hoe je in de Lead Generator een bedrijf met een middenspanningscabine vindt, het verrijkt met telefoon en KBO, belt, en de afspraak doorgeeft aan een collega.',
    html: basis(`<div style="margin:auto 0">
      <div style="margin-bottom:20px">${ecLogo(AB, 30)}</div>
      <div class="ey">Handleiding · Lead Generator</div>
      <h1 style="font-size:44px">Van <em>locatie</em><br>tot <em>afspraak</em></h1>
      <div class="sub" style="max-width:470px">Vinden, verrijken, bellen en doorgeven, in één fiche.</div>
      <div style="display:flex;gap:10px;margin-top:22px;flex-wrap:wrap"><span class="chip">MS-cabine</span><span class="chip">Street View</span><span class="chip">PV</span><span class="chip">KBO</span><span class="chip">Volgende actie</span></div></div>`, { AB, bg: 'b00-basis', breed: 600 }) });

  // 2 · Locatie met MS-cabine
  sc('Locatie met MS-cabine', 'Open de gemeentekaart. De gele bolletjes zijn middenspanningscabines, met hun restcapaciteit. Links staan de bedrijfsparkings, van groot naar klein. Hier kiezen we Industriegebied twee in Veurne, met een cabine op zevenenvijftig meter.',
    'Stap 0 · zoeken', 'Een locatie met<br>een <em>MS-cabine</em>',
    regels(regel('bliksem', 'Geel bolletje = MS-cabine'), regel('kaart', 'Parkings van groot naar klein'), regel('check', 'Afstand tot de cabine in de lijst')),
    '01-kaart', [0, 0.632, 0.225, 0.088]);

  // 3 · Street View
  sc('Street View', 'Ga met de muis over een bolletje, en je ziet meteen het Street View-beeld van de plek, met de restcapaciteit van de cabine voor afname en injectie. Zo weet je in één oogopslag wat er staat.',
    'Street View', 'Kijk eerst,<br>dan <em>bel je</em>',
    regels(regel('oog', 'Street View bij elk bolletje'), regel('bliksem', 'Restcapaciteit afname en injectie'), regel('check', 'Ook bij parkings, PV en bedrijven')),
    '02-cabine-sv', [0.259, 0.13, 0.305, 0.41]);

  // 4 · Luchtfoto + bestaande PV
  sc('Luchtfoto en PV', 'Schakel naar de luchtfoto, en zet de laag bestaande zonnepanelen aan. Elk oranje bolletje is een adres met panelen die al geplaatst zijn, met het vermogen in kilowattpiek.',
    'Luchtfoto', 'Zie de <em>panelen</em><br>die er al liggen',
    regels(regel('kaart', 'Luchtfoto aan'), regel('zon', 'Oranje = PV geplaatst'), regel('check', 'Vermogen in kWp')),
    '03-luchtfoto-pv', [0.341, 0.466, 0.234, 0.286]);

  // 5 · Verrijken
  sc('Verrijken', 'Klik op de plek, en de fiche opent links, in vijf stappen. Stap één: verrijken. Google zoekt het bedrijf op deze plek, en het dakpotentieel: wat er op het dak kan, niet wat er al ligt. Hier vindt Google enkel de zone, dus zoeken we verder.',
    '<span class="stap">1</span>Bedrijf', '<em>Verrijken</em><br>met Google',
    regels(regel('gebouw', 'Bedrijf op deze plek'), regel('zon', 'Dakpotentieel: wat er kan'), regel('pijl', 'Niet juist? Bedrijven in de buurt')),
    '04-verrijk', [0.013, 0.303, 0.351, 0.4]);

  // 6 · Bedrijven in de buurt
  sc('Bedrijven in de buurt', 'Met Bedrijven in de buurt komen alle bedrijven rond de plek op de kaart. Ga met de muis over een blauw bolletje, en je ziet Street View, het adres, de website en het telefoonnummer.',
    '<span class="stap">1</span>Bedrijf', 'Alle bedrijven<br><em>in de buurt</em>',
    regels(regel('kaart', 'Blauw bolletje = bedrijf'), regel('oog', 'Street View in de tooltip'), regel('tel', 'Adres, website en telefoon')),
    '05-buurt', [0.7, 0.23, 0.263, 0.384]);

  // 7 · KBO op het adres + kiezen
  sc('KBO op het adres', 'Onder elk bedrijf staat wat de KBO op dat adres kent. Een vinkje betekent dat naam en adres kloppen. Bedrijven die niet op Google staan, krijgen een eigen rij. Klik om te kiezen, of dubbelklik om meteen verder te gaan.',
    '<span class="stap">1</span>Bedrijf', 'Naam en adres,<br><em>samen</em> in KBO',
    regels(regel('check', 'Vinkje = naam en adres kloppen'), regel('gebouw', 'Ook bedrijven die Google niet kent'), regel('pijl', 'Klik = kiezen, dubbelklik = verder')),
    '06-kies', [0.024, 0.381, 0.329, 0.2]);

  // 8 · Prospect met projectnummer
  sc('De prospect', 'Kies je het bedrijf, dan doorzoekt het systeem de website en de KBO, en krijgt de prospect meteen een projectnummer. Je ziet de officiële naam, het BTW-nummer, de zetel en het installatieadres.',
    '<span class="stap">4</span>Prospectfiche', 'Meteen een<br><em>projectnummer</em>',
    regels(regel('check', 'Website en KBO doorzocht'), regel('gebouw', 'Officiële naam, BTW, zetel'), regel('kaart', 'Installatieadres')),
    '07-prospect', [0.013, 0.37, 0.351, 0.2]);

  // 9 · Telefoon en bellen
  sc('Telefoon en bellen', 'Alle telefoonnummers staan erbij, met hun bron: Google of de website. Vind je niets, dan zoekt de knop Zoek telefoon op het web verder, met de KBO-naam en het adres, en met één klik op het nummer bel je meteen.',
    '<span class="stap">4</span>Bellen', 'Alle nummers,<br><em>met hun bron</em>',
    regels(regel('tel', 'Google en website'), regel('check', 'Niets? Zoek op het web'), regel('pijl', 'Klik op het nummer = bellen')),
    '07-prospect', [0.013, 0.625, 0.351, 0.135]);

  // 10 · Rechtspersoon kiezen
  sc('Rechtspersoon', 'Twijfelt het systeem over de rechtspersoon, dan kies je zelf, met één klik. Hier staat het BTW-nummer op de website, en ligt de zetel in Koksijde. De andere ondernemingen op hetzelfde adres staan eronder.',
    '<span class="stap">4</span>KBO', 'De juiste<br><em>rechtspersoon</em>',
    regels(regel('check', 'BTW op de website'), regel('kaart', 'Ondernemingen op hetzelfde adres'), regel('pijl', 'Eén klik = gekozen')),
    '08-kbo', [0.098, 0.541, 0.26, 0.37]);

  // 11 · Op de site
  sc('Op de site', 'Stap twee: wat staat er op de site? Vink de middenspanningscabine aan, of dubbelklik erop. Ga je met de muis over een rij, dan licht het punt op de kaart op. Met een eigen cabine is de aansluiting middenspanning.',
    '<span class="stap">2</span>Op de site', 'Cabine, PV<br>en <em>parking</em>',
    regels(regel('bliksem', 'Cabine aanvinken = MS'), regel('zon', 'Bestaande PV aanvinken'), regel('oog', 'Hover = punt op de kaart')),
    '09-site', [0.024, 0.185, 0.329, 0.4]);

  // 12 · Wat we bouwen
  sc('Wat we bouwen', 'Stap drie: wat we bouwen. Neem het dakpotentieel over, of vul je eigen schatting in. Het systeem rekent de omvormers en de cabine uit, en je noteert de parking en of er laadpalen nodig zijn.',
    '<span class="stap">3</span>Wat we bouwen', 'kWp, omvormers<br>en <em>cabine</em>',
    regels(regel('zon', 'kWp: dakpotentieel of eigen schatting'), regel('bliksem', 'Omvormers en cabinestaffel'), regel('check', 'Parking en laadpalen')),
    '10-bouw', [0.024, 0.27, 0.329, 0.19]);

  // 13 · Gesprek en volgende actie voor Jan
  sc('Gesprek en volgende actie', 'Na het gesprek noteer je wat er gezegd werd, en de volgende actie. Hier: op bezoek gaan, voor Jan van ECS Power, tegen vijftien december. Bewaar, en Jan krijgt een mail, en ziet de actie in Projecten.',
    '<span class="stap">5</span>Volgende actie', 'Het gesprek,<br>en <em>wie</em> volgt op',
    regels(regel('tel', 'Verslag van het gesprek'), regel('pijl', 'Volgende actie: op bezoek'), regel('klok', 'Voor wie en tegen wanneer'), regel('check', 'Mail + zichtbaar in Projecten')),
    '11-gesprek', [0.013, 0.446, 0.351, 0.314]);

  // 14 · Boodschap
  L.push({ titel: 'Boodschap', tekst: 'Van locatie tot afspraak: vinden, verrijken, bellen en doorgeven, in één fiche.',
    html: basis(`<div style="margin:auto 0"><div style="margin-bottom:20px">${ecLogo(AB, 28)}</div>
      <div style="font-size:40px;font-weight:800;line-height:1.18">Van locatie<br>tot afspraak.</div>
      <div style="margin-top:18px;font-size:24px;font-weight:700;color:${GROEN};line-height:1.3">Vinden · verrijken ·<br>bellen · doorgeven</div>
      <div style="margin-top:18px;font-size:19px;color:#dfe6f0">In één fiche, in de Lead Generator.</div></div>`, { AB, bg: 'kmo-transitie-3', pos: 'right center', breed: 600 }) });

  // 15 · Eindbeeld
  L.push({ titel: 'Slot', eind: true, tekst: 'Open de Lead Generator in Energie-Compas, en probeer het zelf.',
    html: basis(`<div style="display:flex;height:100%;align-items:center;justify-content:space-between;gap:40px">
      <div><div style="margin-bottom:20px">${ecLogo(AB, 30)}</div>
        <div class="ey">Probeer het zelf</div><div style="font-size:54px;font-weight:800;line-height:1.05">Open de<br><span style="color:${GROEN}">Lead Generator</span></div>
        <div style="font-size:17px;color:#cdd6e3;margin-top:18px;line-height:1.5">${esc(String(link).replace(/^https?:\/\//, ''))}</div></div>
      <div style="text-align:center"><div style="background:#fff;border-radius:16px;padding:14px;width:236px;height:236px"><img src="${qr}" style="width:208px;height:208px;display:block"></div><div style="font-size:13px;color:#b9c4d6;margin-top:10px">Scan · Lead Generator</div></div></div>
      <div style="position:absolute;left:54px;bottom:22px;font-size:11px;color:#8193ad;letter-spacing:.5px">Stem gegenereerd met AI · Street View en kaartbeelden © Google · Fluctus.net CVSO</div>`, { AB, breed: BW, merk: false, css: '.pn{padding:40px 90px 50px 90px}' }) });
  return L;
}
module.exports = { beelden, BW, BH };
