'use strict';
// Uitlegvideo «Van bezoek tot Compas» — de werking van de digitale omgeving, voor het installateursteam (ewb.js 1.18.0, Johan 19-12-2026).
//   Zes delen (elk een eigen video, samen één rondleiding op een niet-openbare pagina met hoofdstukken):
//     1 Overzicht · 2 Energie-Bezoek · 3 Compas: ontwerp · 4 Compas: offerte · 5 Compas: rapporten · 6 Catalogus
//   Elk deel opent met een hoofdstukkaart (alle delen, het huidige gemarkeerd) en sluit met «in het kort» + het volgende deel,
//   zodat je lineair kan kijken of meteen naar een blok springt.
// Schermen: fluctus-web ec-img/uitleg-ecs/*.jpg — echt dosjee, maar GEANONIMISEERD (Voorbeeldklant, FLX-VBD-0001, Voorbeeldstraat),
//   zonder merk van de installateur of de bordenbouwer, prijzen en marges onscherp gemaakt. De offerte zelf is het demovoorbeeld.
// Stijl: EK-videostijl (16-11) — je-vorm, titels niet letterlijk voorlezen, getallen voluit, «dosjee», AI-stem vermelden.

const BW = 1120, BH = 630;
const GROEN = '#05B050', NAVY = '#101a30';
const esc = s => String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');

function basis(inhoud, o = {}) {
  const AB = o.AB;
  const bg = o.bg ? `url('${AB}/ec-img/campagne/${o.bg}.jpg') ${o.pos || 'right center'}/${o.maat || '175% auto'} no-repeat` : `radial-gradient(ellipse at 50% 40%,#22345c 0%,#14203a 65%)`;
  const sluier = o.bg ? `linear-gradient(90deg,${NAVY} 0%,${NAVY} 62%,rgba(16,26,48,.88) 70%,rgba(16,26,48,.3) 86%,rgba(16,26,48,.12) 100%)` : 'none';
  return `<!doctype html><html><head><meta charset="utf-8"><link href="https://fonts.googleapis.com/css2?family=Poppins:wght@400;500;600;700;800&display=swap" rel="stylesheet">
<style>*{margin:0;padding:0;box-sizing:border-box}
body{width:${BW}px;height:${BH}px;overflow:hidden;font-family:Poppins,Arial,sans-serif;color:#fff;background:${bg};position:relative}
.sl{position:absolute;inset:0;background:${sluier}}
.pn{position:absolute;top:0;bottom:0;left:0;width:${o.breed || 600}px;padding:40px 40px 40px 54px;display:flex;flex-direction:column;justify-content:center}
.ey{display:flex;align-items:center;gap:10px;color:${GROEN};font-weight:600;letter-spacing:2.5px;text-transform:uppercase;font-size:12.5px;margin-bottom:12px}
.ey:before{content:'';width:3px;height:16px;background:${GROEN};display:block}
h1{font-size:34px;line-height:1.14;font-weight:700;letter-spacing:-.3px}
h1 em{font-style:normal;color:${GROEN}}
.sub{font-size:15.5px;color:#b9c4d6;line-height:1.5;margin-top:12px}
.band{position:absolute;left:0;right:0;bottom:0;height:6px;background:${GROEN}}
.merk{position:absolute;left:54px;bottom:20px;font-size:10.5px;font-weight:700;letter-spacing:1.5px;color:#9fb0c8}
.ai{position:absolute;right:30px;bottom:18px;font-size:10.5px;color:#8fa0b8}
.kaart{background:rgba(255,255,255,.06);border:1px solid rgba(255,255,255,.13);border-radius:14px;padding:14px 16px}
.chip{display:inline-flex;align-items:center;gap:8px;padding:6px 13px;border-radius:999px;background:rgba(5,176,80,.14);border:1px solid rgba(5,176,80,.55);color:#dff7e8;font-size:13.5px;font-weight:600}
${o.css || ''}</style></head><body><div class="sl"></div>${o.los || ''}<div class="pn">${inhoud}</div><div class="merk">${o.merkTekst || 'ENERGIE-COMPAS · VAN BEZOEK TOT COMPAS'}</div>${o.ai ? '<div class="ai">Stem gegenereerd met AI</div>' : ''}<div class="band"></div></body></html>`;
}

const IC = {
  check: '<path d="M5 12l5 5 9-10"/>',
  pijl: '<path d="M5 12h14M13 6l6 6-6 6"/>',
  kalender: '<rect x="3" y="5" width="18" height="16" rx="2"/><path d="M3 10h18M8 3v4M16 3v4"/>',
  gsm: '<rect x="7" y="2" width="10" height="20" rx="2"/><path d="M11 18h2"/>',
  pc: '<rect x="3" y="4" width="18" height="12" rx="2"/><path d="M8 20h8M12 16v4"/>',
  foto: '<rect x="3" y="6" width="18" height="14" rx="2"/><circle cx="12" cy="13" r="3.5"/><path d="M8 6l2-2h4l2 2"/>',
  kompas: '<circle cx="12" cy="12" r="9"/><path d="M15.5 8.5l-2 5-5 2 2-5z"/>',
  grafiek: '<path d="M4 20V4M4 20h16M8 16l4-5 3 3 5-7"/>',
  doc: '<path d="M6 3h8l4 4v14H6z"/><path d="M14 3v4h4M9 12h6M9 16h6"/>',
  bord: '<rect x="5" y="3" width="14" height="18" rx="2"/><path d="M9 7h6M9 11h6M9 15h3"/>',
  pen: '<path d="M4 20l4-1 11-11-3-3L5 16z"/><path d="M14 6l3 3"/>',
  procent: '<path d="M19 5L5 19"/><circle cx="7" cy="7" r="2.5"/><circle cx="17" cy="17" r="2.5"/>',
  bank: '<path d="M3 10l9-6 9 6M5 10v8M9.5 10v8M14.5 10v8M19 10v8M3 20h18"/>',
  boek: '<path d="M4 4h7a3 3 0 0 1 3 3v13a2 2 0 0 0-2-2H4zM20 4h-5a3 3 0 0 0-3 3"/><path d="M20 4v14h-6"/>',
  slot: '<rect x="5" y="11" width="14" height="10" rx="2"/><path d="M8 11V7a4 4 0 0 1 8 0v4"/>',
  open: '<rect x="5" y="11" width="14" height="10" rx="2"/><path d="M8 11V7a4 4 0 0 1 7.5-2"/>',
  mensen: '<circle cx="9" cy="8" r="3"/><path d="M3 20a6 6 0 0 1 12 0"/><circle cx="17" cy="9" r="2.5"/><path d="M15 20a5 5 0 0 1 6-4.8"/>',
  zon: '<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/>',
  batterij: '<rect x="3" y="7" width="16" height="10" rx="2"/><path d="M21 11v2M7 10v4M11 10v4"/>',
  wagen: '<path d="M3 13l2-5h14l2 5v4H3z"/><circle cx="7.5" cy="17" r="1.6"/><circle cx="16.5" cy="17" r="1.6"/>',
  mail: '<rect x="3" y="5" width="18" height="14" rx="2"/><path d="M3 7l9 6 9-6"/>',
  euro: '<path d="M17 6.5A7 7 0 1 0 17 17.5M4 10h9M4 14h9"/>'
};
const ic = (k, s = 22, kl = '#fff', w = 1.8) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="${kl}" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round">${IC[k] || IC.check}</svg>`;

// browserkader met een schermafbeelding (ec-img/uitleg-ecs/<naam>.jpg); crop = [x, y, b, h] in bronpixels, mk = markering [x,y,b,h] in fracties van de uitsnede
function scherm(AB, naam, crop, url, mk, o = {}) {
  const [cx, cy, cw, ch] = crop, bw = 1280, bh = o.bh || 767;
  const maxW = o.maxW || 640, maxH = o.maxH || 540, s = Math.min(maxW / cw, (maxH - 30) / ch), W = Math.round(cw * s), H = Math.round(ch * s);
  const m = mk ? `<div style="position:absolute;left:${Math.round(mk[0] * W) - 4}px;top:${30 + Math.round(mk[1] * H) - 4}px;width:${Math.round(mk[2] * W) + 8}px;height:${Math.round(mk[3] * H) + 8}px;border:3px solid ${GROEN};border-radius:9px;box-shadow:0 0 0 9999px rgba(1,4,9,.28),0 0 20px rgba(5,176,80,.7)"></div>` : '';
  return `<div style="position:absolute;right:${o.right != null ? o.right : 34}px;top:50%;transform:translateY(-50%);width:${W}px;background:#fff;border-radius:12px;overflow:hidden;box-shadow:0 22px 60px rgba(0,0,0,.55),0 0 0 1px rgba(255,255,255,.18)">
    <div style="height:30px;background:#e8ecf2;display:flex;align-items:center;gap:7px;padding:0 12px"><i style="width:10px;height:10px;border-radius:50%;display:block;background:#ff5f57"></i><i style="width:10px;height:10px;border-radius:50%;display:block;background:#febc2e"></i><i style="width:10px;height:10px;border-radius:50%;display:block;background:#28c840"></i><div style="flex:1;margin-left:10px;height:19px;border-radius:6px;background:#fff;color:#5b6b85;font-size:11px;line-height:19px;padding:0 10px;font-family:Arial,sans-serif;white-space:nowrap;overflow:hidden">${esc(url)}</div></div>
    <div style="position:relative;width:${W}px;height:${H}px;overflow:hidden"><img src="${AB}/ec-img/uitleg-ecs/${naam}.jpg" style="position:absolute;left:${-Math.round(cx * s)}px;top:${-Math.round(cy * s)}px;width:${Math.round(bw * s)}px;height:${Math.round(bh * s)}px;max-width:none"></div>${m}</div>`;
}

const DELEN = [
  { n: 1, kort: 'Overzicht', titel: 'De reis van bezoek tot Compas', bg: 'w01-di' },
  { n: 2, kort: 'Energie-Bezoek', titel: 'Het bezoek, op gsm en pc', bg: 'w03-di' },
  { n: 3, kort: 'Compas · ontwerp', titel: 'Van data naar ontwerp', bg: 'kmo-transitie-4' },
  { n: 4, kort: 'Compas · offerte', titel: 'Van ontwerp naar offerte', bg: 'kmo-transitie-6' },
  { n: 5, kort: 'Compas · rapporten', titel: 'Rapporten en documenten', bg: 'w02-di' },
  { n: 6, kort: 'Catalogus', titel: 'De catalogus in detail', bg: 'kmo-transitie-3' }
];

function beelden({ AB, qr, link, deel }) {
  const D = DELEN.find(d => d.n === +deel) || DELEN[0];
  const L = [];
  const U_EK = 'energie-compas.eu/apps/ek · Voorbeeldklant', U_EB = 'energie-compas.eu/apps/bezoek · FLX-VBD-0001', U_OF = 'energie-compas.eu/apps/offerte · voorbeeld', U_KAT = 'energie-compas.eu/apps/catalogus';
  const merk = 'ENERGIE-COMPAS · DEEL ' + D.n + ' · ' + D.kort.toUpperCase();
  const ey = t => `<div class="ey">${t}</div>`;
  const regel = (t, k = 'check') => `<div style="display:flex;gap:10px;align-items:flex-start;font-size:14.5px;line-height:1.4">${ic(k, 18, GROEN, 2.4)}<span>${t}</span></div>`;
  const regels = (...r) => `<div style="display:flex;flex-direction:column;gap:9px;margin-top:16px">${r.map(x => Array.isArray(x) ? regel(x[0], x[1]) : regel(x)).join('')}</div>`;
  const metScherm = (titel, tekst, kop, lijst, naam, crop, url, mk, o = {}) => L.push({ titel, tekst,
    html: basis(`${ey(o.ey || D.kort)}<h1 style="font-size:${o.fs || 27}px">${kop}</h1>${lijst ? regels(...lijst) : ''}`, { AB, breed: o.breed || 400, los: scherm(AB, naam, crop, url, mk, o), merkTekst: merk }) });
  const groot = (titel, tekst, kop, naam, crop, url, mk, o = {}) => L.push({ titel, tekst,   // schermvullend, titel bovenaan
    html: basis(`<div style="position:absolute;top:26px;left:54px;right:54px">${ey(o.ey || D.kort)}<h1 style="font-size:24px">${kop}</h1></div>`, { AB, breed: BW, los: scherm(AB, naam, crop, url, mk, Object.assign({ maxW: 1010, maxH: 470, right: 55 }, o, { css: '' })), css: '.pn{justify-content:flex-start}', merkTekst: merk }) });
  const kaartDelen = (huidig, na) => `<div style="display:flex;flex-direction:column;gap:7px;margin-top:20px">${DELEN.map(d => {
    const nu = d.n === huidig, klaar = na ? d.n <= huidig : d.n < huidig;
    return `<div style="display:flex;gap:12px;align-items:center;padding:8px 14px;border-radius:11px;${nu ? `background:rgba(5,176,80,.18);border:1px solid rgba(5,176,80,.7)` : 'background:rgba(255,255,255,.05);border:1px solid rgba(255,255,255,.10)'}">
      <span style="width:26px;height:26px;border-radius:50%;display:flex;align-items:center;justify-content:center;font-size:13px;font-weight:700;${nu ? `background:${GROEN};color:#fff` : klaar ? 'background:rgba(5,176,80,.35);color:#fff' : 'background:rgba(255,255,255,.12);color:#cdd6e3'}">${klaar && !nu ? '✓' : d.n}</span>
      <span style="font-size:15px;font-weight:${nu ? 700 : 500};color:${nu ? '#fff' : '#c4cede'}">${d.kort}</span><span style="font-size:12.5px;color:#8fa0b8;margin-left:auto">${d.titel}</span></div>`; }).join('')}</div>`;
  const NUM = ['', 'één', 'twee', 'drie', 'vier', 'vijf', 'zes'];
  const voor = (spreek) => L.push({ titel: 'Deel ' + D.n + ': ' + D.kort, tekst: spreek,
    html: basis(`${ey('Van bezoek tot Compas · deel ' + D.n + ' van 6')}<h1>${D.titel}</h1>${kaartDelen(D.n, false)}`, { AB, bg: D.bg, breed: 640, merkTekst: merk, ai: true }) });
  const na = (kort, spreek) => {
    const V = DELEN.find(d => d.n === D.n + 1);
    L.push({ titel: 'Deel ' + D.n + ' in het kort', tekst: spreek,
      html: basis(`${ey('Deel ' + D.n + ' in het kort')}<h1 style="font-size:30px">${D.kort}</h1>${regels(...kort)}
        ${V ? `<div class="kaart" style="margin-top:22px;display:flex;gap:12px;align-items:center">${ic('pijl', 22, GROEN, 2.4)}<div><div style="font-size:11.5px;color:#9fb0c8;font-weight:700;letter-spacing:1.4px">VOLGENDE · DEEL ${V.n}</div><div style="font-size:16px;font-weight:700">${V.kort} — ${V.titel}</div></div></div>` : ''}`, { AB, bg: D.bg, breed: 620, merkTekst: merk, ai: true }) });
  };
  const flow = (stappen, akt) => `<div style="display:flex;align-items:stretch;gap:5px;margin-top:22px">${stappen.map((f, i) => `<div class="kaart" style="flex:1;padding:11px 7px;text-align:center;${i === akt ? 'border-color:rgba(5,176,80,.8);background:rgba(5,176,80,.14)' : ''}"><div style="width:38px;height:38px;margin:0 auto;border-radius:11px;background:rgba(5,176,80,.16);display:flex;align-items:center;justify-content:center">${ic(f[0], 21, GROEN, 2)}</div><div style="font-size:13.5px;font-weight:700;margin-top:7px">${f[1]}</div><div style="font-size:11.5px;color:#b9c4d6;margin-top:3px;line-height:1.35">${f[2]}</div></div>${i < stappen.length - 1 ? `<div style="align-self:center">${ic('pijl', 15, GROEN, 2.4)}</div>` : ''}`).join('')}</div>`;

  // ═══════════════════════════ DEEL 1 · OVERZICHT
  if (D.n === 1) {
    L.push({ titel: 'Aankondiging', tekst: 'Welkom bij deze rondleiding. Je ziet hoe een project loopt, van het eerste bezoek tot in Energie-Compas: het ontwerp, de o-ferte, de rapporten en de catalogus. De rondleiding bestaat uit zes delen. Je kan ze na elkaar bekijken, of meteen naar het deel springen dat je nodig hebt. De stem die je hoort, is gemaakt met AI.',
      html: basis(`${ey('Rondleiding · voor het team')}<h1 style="font-size:40px">Van bezoek<br>tot <em>Compas</em></h1>
        <div class="sub">Hoe de digitale omgeving je helpt: van de eerste afspraak tot de getekende offerte en de energiestudie.</div>
        <div style="display:flex;gap:7px;margin-top:20px;flex-wrap:wrap">${DELEN.map(d => `<span class="chip">${d.n} · ${d.kort}</span>`).join('')}</div>
        <div style="font-size:12px;color:#8fa0b8;margin-top:22px">Echte schermen, geanonimiseerd · prijzen en marges onscherp · stem gegenereerd met AI</div>`, { AB, bg: 'b00-basis', breed: 620, merkTekst: merk }) });
    voor('Deel één geeft het overzicht: hoe we van een bezoek naar Energie-Compas gaan, en wat er onderweg gebeurt.');
    const fasen = [['kalender', 'Afspraak', 'voorbereid'], ['gsm', 'Bezoek', 'ter plaatse'], ['grafiek', 'Analyse', 'profiel en rooster'], ['doc', 'Offerte', 'per variant'], ['mensen', 'Besproken', 'met de klant'], ['pen', 'Getekend', 'digitaal'], ['bord', 'Uitvoering', 'en studie']];
    L.push({ titel: 'Zeven fasen', tekst: 'Elk dosjee volgt dezelfde zeven fasen: de afspraak, het bezoek, de analyse, de o-ferte, het gesprek met de klant, de handtekening en de uitvoering. Bovenaan elk dosjee zie je meteen in welke fase het project zit, en wat de volgende stap is.',
      html: basis(`${ey('Het traject')}<h1 style="font-size:30px">Eén dossier, <em>zeven fasen</em></h1><div class="sub">Bovenaan elk dossier: de fase en de volgende stap.</div>${flow(fasen, -1)}`, { AB, breed: BW, css: '.pn{padding:40px 50px}', merkTekst: merk }) });
    L.push({ titel: 'Voorbereiding bij de afspraak', tekst: 'Het werk begint al bij het inplannen van de afspraak. Met het adres en het ondernemingsnummer haalt het systeem de luchtfoto en de dakvlakken op, de dichtstbijzijnde middenspanningscabine en de bedrijfsgegevens. Geeft de klant toestemming voor zijn meetdata bij Fluvius, dan ligt ook zijn verbruiksprofiel per kwartier klaar. Zo komt de verkoper goed voorbereid binnen.',
      html: basis(`${ey('Bij de afspraak')}<h1 style="font-size:30px">De verkoper komt<br><em>voorbereid</em> binnen</h1>${regels(['Luchtfoto en dakvlakken van de site', 'zon'], ['De middenspanningscabine in de buurt', 'bord'], ['Bedrijfsgegevens uit de KBO', 'doc'], ['Verbruik per kwartier via Fluvius, met toestemming', 'grafiek'])}`, { AB, bg: 'kmo-transitie-2', breed: 600, merkTekst: merk }) });
    L.push({ titel: 'Ter plaatse', tekst: 'Ter plaatse leg je alles vast in het Energie-Bezoek: de aansluiting en de cabine, het verbruik, de laadbehoefte, en foto\'s van de borden en de daken. Uit die gegevens rekent de app meteen een eerste indicatie: wat zonnepanelen, een batterij en laden kunnen opleveren. Die toon je aan tafel. Het is nog geen o-ferte, maar het wekt vertrouwen: je praat over zijn eigen site en zijn eigen cijfers.',
      html: basis(`${ey('Ter plaatse')}<h1 style="font-size:30px">Data en foto's,<br>meteen een <em>indicatie</em></h1>${regels(['Aansluiting, cabine en verbruik', 'bord'], ['Laadbehoefte en wagenpark', 'wagen'], ["Foto's van borden en daken", 'foto'], ['Eerste indicatie aan tafel: vertrouwen', 'check'])}`, { AB, bg: 'w03-di', breed: 600, merkTekst: merk }) });
    L.push({ titel: 'Gsm en pc', tekst: 'Het Energie-Bezoek werkt op de smartphone, en evengoed op de pc. Foto\'s neem je het makkelijkst met je gsm. De resultaten toon je beter op een groot scherm. Wat je op het ene toestel invult, staat meteen op het andere.',
      html: basis(`${ey('Gsm én pc')}<h1 style="font-size:28px">Foto's met de gsm,<br>resultaten op de <em>pc</em></h1>${regels(['Zelfde dossier op elk toestel', 'gsm'], ['Grote schermen voor het gesprek', 'pc'])}`, { AB, breed: 360, los: scherm(AB, 'b-gsm', [20, 6, 1245, 752], 'energie-compas.eu/apps/bezoek · op de smartphone', null, { maxW: 700, maxH: 520 }), merkTekst: merk }) });
    const over = [['gsm', 'Energie-Bezoek', 'data en foto\'s'], ['grafiek', 'Profieldata', 'kwartier per kwartier'], ['kompas', 'Ontwerp', 'alle combinaties'], ['boek', 'Catalogus', 'methode prijs en marge'], ['doc', 'Offerte', 'per variant']];
    L.push({ titel: 'Overdracht naar Compas', tekst: 'Na het bezoek gaat het dosjee met één knop naar Energie-Compas. Daar komt er meer data bij, vooral het gemeten verbruiksprofiel. Energie-Compas rekent alle combinaties door en maakt een ontwerp. Dat ontwerp wordt een o-ferte, op basis van de catalogus en van vaste methodes voor de prijzen en de marges.',
      html: basis(`${ey('Overdracht')}<h1 style="font-size:30px">Van bezoek naar <em>Compas</em>: meer data, een ontwerp, een offerte</h1>${flow(over, -1)}`, { AB, breed: BW, css: '.pn{padding:40px 50px}', merkTekst: merk }) });
    const of = [['doc', 'Lastenboek', 'uit het ontwerp'], ['mail', 'Naar de leverancier', 'van het ontkoppelbord'], ['bord', 'Offerte terug', 'prijs en levertermijn'], ['euro', 'Verrekend', 'in de offerte']];
    L.push({ titel: 'Het ontkoppelbord', tekst: 'In de o-fertefase maakt Energie-Compas ook het lastenboek voor het netontkoppelbord. Dat gaat naar de leverancier van het bord. Die stuurt zijn o-ferte terug, en die wordt meteen verrekend in de o-ferte voor de klant. Tot dan rekent Energie-Compas met een schatting op basis van eerdere borden.',
      html: basis(`${ey('Offertefase')}<h1 style="font-size:30px">Het lastenboek voor het <em>ontkoppelbord</em></h1>${flow(of, -1)}<div class="sub" style="margin-top:18px">Tot de offerte terug is: een schatting op basis van eerdere borden.</div>`, { AB, breed: BW, css: '.pn{padding:40px 50px}', merkTekst: merk }) });
    const tk = [['pen', 'Digitaal tekenen', 'link, code, handtekening'], ['check', 'Bevestiging', 'met getekende pdf'], ['doc', 'Energiestudie', 'met het sjabloon'], ['procent', 'Investeringsaftrek', 'verhoogd']];
    L.push({ titel: 'Tekenen en energiestudie', tekst: 'De bedoeling is dat de klant de o-ferte digitaal ondertekent. Daarna maken we werk van de energiestudie. Die is nodig om in aanmerking te komen voor de verhoogde investeringsaftrek: in de praktijk zo\'n tien procent steun op de aanvaarde investeringen.',
      html: basis(`${ey('Na het akkoord')}<h1 style="font-size:30px">Digitaal tekenen, dan de <em>energiestudie</em></h1>${flow(tk, -1)}<div class="sub" style="margin-top:18px">Verhoogde investeringsaftrek: in de praktijk ± 10 % steun op de aanvaarde investeringen.</div>`, { AB, breed: BW, css: '.pn{padding:40px 50px}', merkTekst: merk }) });
    na(['Zeven fasen in één dossier', 'Voorbereid bij de afspraak', 'Indicatie ter plaatse, op gsm en pc', 'Ontwerp en offerte in Compas', 'Ontkoppelbord, tekenen, energiestudie'],
      'Kort samengevat: elk dosjee volgt zeven fasen. Je bent voorbereid bij de afspraak, je toont ter plaatse een eerste indicatie, en Energie-Compas maakt het ontwerp en de o-ferte, tot de handtekening en de energiestudie. In deel twee kijken we naar het bezoek zelf.');
  }

  // ═══════════════════════════ DEEL 2 · ENERGIE-BEZOEK
  if (D.n === 2) {
    voor('Deel twee: het Energie-Bezoek, de app die je ter plaatse gebruikt, op de gsm of op de pc.');
    groot('Projecten op de gsm', 'Op de smartphone opent het Energie-Bezoek met je projecten. Je zoekt op projectnummer, naam of gemeente, en je ziet per project in welke fase het zit en wat de volgende actie is. In een project wissel je met de tabs onderaan de kop: locatie, factuur, zon, laden, flex en conclusie.',
      'Je projecten, de fase en de <em>volgende actie</em>', 'b-gsm', [20, 6, 1245, 752], 'energie-compas.eu/apps/bezoek · op de smartphone', null);
    metScherm('Locatie', 'Alles start bij de locatie. Je ziet de luchtfoto met het dakvlak en de middenspanningscabine van de klant. Je duidt de cabine aan op de foto, en je vult de bedrijfsgegevens en de contactpersoon in. Met de cameraknop rechtsonder voeg je meteen foto\'s toe aan het dosjee.',
      'De <em>luchtfoto</em>, het dak en de cabine', [['Dakvlak en cabine op de luchtfoto', 'zon'], ['Bedrijf en contactpersoon', 'mensen'], ["Foto's met de cameraknop", 'foto']], 'b-locatie', [355, 120, 570, 647], U_EB, [0.01, 0.1, 0.98, 0.48], { maxW: 520, right: 90 });
    metScherm('Zon', 'Bij zon zie je hoeveel panelen er op het dak passen, het vermogen, de jaarlijkse productie en de opbrengst per kilowattpiek. Het legplan staat vergrendeld, zodat het niet per ongeluk verandert. Wil je het aanpassen, dan ontgrendel je het eerst.',
      'Panelen, vermogen en <em>productie</em>', [['Panelen en vermogen per dakvlak', 'zon'], ['Productie en specifieke opbrengst', 'grafiek'], ['Legplan vergrendeld', 'slot']], 'b-zon', [355, 120, 570, 647], U_EB, [0.02, 0.69, 0.96, 0.2], { maxW: 520, right: 90 });
    metScherm('Laden', 'Bij laden kies je de aansluiting, laagspanning of een eigen cabine, en het aantal wagens per jaar: personenwagens, bestelwagens en vrachtwagens. Daaronder zet je de laadpalen op het legplan, met het aansluitpunt.',
      'Wagens per jaar en <em>laadpalen</em>', [['Laagspanning of eigen cabine', 'bord'], ['Wagens per jaar, dag of nacht', 'wagen'], ['Laadpalen op het legplan', 'check']], 'b-laden', [355, 125, 570, 642], U_EB, [0.02, 0.0, 0.96, 0.4], { maxW: 520, right: 90 });
    metScherm('Factuur', 'Bij factuur zie je het verbruik per jaar en het piekvermogen. Komt de factuur of het profiel later binnen, dan vernieuw je die cijfers met één klik. Meteen eronder staat de eerste indicatie.',
      'Verbruik en <em>piek</em>', [['Verbruik per jaar en piekvermogen', 'grafiek'], ['Dezelfde cijfers als in Compas', 'check']], 'b-factuur', [355, 125, 570, 642], U_EB, [0.02, 0.0, 0.96, 0.27], { maxW: 520, right: 90 });
    metScherm('Conclusie', 'De conclusie is wat je aan tafel toont: het rendement, de terugverdientijd en de batterij die het best past. Het is een indicatie, geen o-ferte. Met de groene knop onderaan open je het dosjee in Energie-Compas, met alles wat je ter plaatse invulde.',
      'De <em>indicatie</em> voor de klant', [['Rendement en terugverdientijd', 'grafiek'], ['Een indicatie, nog geen offerte', 'check'], ['Met één knop naar Energie-Compas', 'pijl']], 'b-conclusie', [355, 125, 570, 642], U_EB, [0.02, 0.92, 0.96, 0.08], { maxW: 520, right: 90 });
    na(['Projecten, fase en volgende actie', 'Locatie, dak en cabine', 'Zon, laden en verbruik', 'Indicatie aan tafel', 'Eén knop naar Compas'],
      'Kort samengevat: in het Energie-Bezoek vind je je projecten, leg je de site vast met de luchtfoto en foto\'s, vul je zon, laden en verbruik aan, en toon je een eerste indicatie. Met één knop gaat het dosjee naar Energie-Compas. Daar gaan we in deel drie verder, met het ontwerp.');
  }

  // ═══════════════════════════ DEEL 3 · COMPAS ONTWERP
  if (D.n === 3) {
    voor('Deel drie: Energie-Compas, van de data naar het ontwerp.');
    metScherm('Bedrijf en contact', 'In Energie-Compas vind je dezelfde gegevens terug als in het bezoek. Bij locatie staan het bedrijf en het installatieadres, het ondernemingsnummer en de contactpersoon. Met de knop KBO vul je de officiële gegevens aan. Pas je hier iets aan, dan past het overal aan: in het dosjee, de o-ferte en de documenten.',
      'Eén bron voor de <em>klantgegevens</em>', [['Bedrijf, adres en ondernemingsnummer', 'doc'], ['Aanvullen uit de KBO', 'check'], ['Eén keer invullen, overal juist', 'check']], 'c-locatie', [180, 250, 920, 573], U_EK, [0.03, 0.27, 0.95, 0.68], { bh: 823 });
    metScherm('Dossierbeheer', 'Bij dosjee staat het beheer: wat er al binnen is, de volgende actie met wie en wanneer, en het logboek van alles wat gebeurde. Zet je de volgende actie op afgewerkt, dan schuift ze naar het logboek en typ je meteen de volgende.',
      'Volgende actie en <em>logboek</em>', [['Wat er binnen is: factuur, profielen', 'doc'], ['De volgende actie: wie en wanneer', 'kalender'], ['Logboek van elke stap', 'boek']], 'c-dossier', [180, 395, 920, 350], U_EK, [0.03, 0.44, 0.95, 0.53], { bh: 823 });
    metScherm('Meetprofiel', 'De cijfers komen bij voorkeur uit het gemeten profiel: elf of twaalf maanden verbruik per kwartier. Geen meting? Dan rekenen we met een standaardprofiel voor de sector. Met de profielanalyse zie je hoe het verbruik over de dag en het jaar loopt.',
      'Gemeten <em>kwartierdata</em>', [['Eigen profiel, kwartier per kwartier', 'grafiek'], ['Anders: standaardprofiel van de sector', 'check'], ['Profielanalyse in één klik', 'grafiek']], 'c-profiel', [180, 400, 920, 240], U_EK, [0.02, 0.46, 0.55, 0.3], { bh: 823 });
    metScherm('Wat bouwen we', 'Bij wat wil je bouwen laat je zonnepanelen en batterij op automatisch: Energie-Compas rekent alle groottes door en kiest de beste. Daaronder vul je het laadplein in, met het soort voertuig, het aantal en wanneer ze laden.',
      'Zon en batterij <em>automatisch</em>, laadplein op maat', [['Alle groottes doorgerekend', 'zon'], ['Laadplein: voertuigen en laadmoment', 'wagen']], 'c-bouwen', [180, 250, 920, 573], U_EK, [0.02, 0.27, 0.96, 0.5], { bh: 823 });
    metScherm('Het rooster', 'Het rooster is het hart van het ontwerp. Elke combinatie van zonnepanelen en batterij wordt een volledig jaar doorgerekend, kwartier per kwartier, met de marktprijzen van de voorbije twaalf maanden. Je ziet per vakje het rendement, de piek en andere kerncijfers. De gekozen combinatie staat gemarkeerd.',
      'Alle combinaties, <em>een volledig jaar</em>', [['Elke combinatie zon en batterij', 'zon'], ['Kwartier per kwartier, echte prijzen', 'grafiek'], ['Rendement, piek en meer per vakje', 'check']], 'c-rooster', [180, 120, 920, 703], U_EK, [0.08, 0.27, 0.9, 0.35], { bh: 823 });
    metScherm('Heatmap', 'De analyse toont het verbruik als een heatmap: elk vakje is één uur van het jaar. Hoe donkerder, hoe meer je van het net haalt. Je vergelijkt het verbruik vandaag met het verbruik mét de installatie en slimme sturing.',
      'Het verbruik, <em>uur per uur</em>', [['Elk vakje één uur van het jaar', 'grafiek'], ['Vandaag tegenover met installatie', 'check']], 'c-heatmap', [180, 130, 920, 693], U_EK, [0.02, 0.0, 0.96, 0.6], { bh: 823 });
    metScherm('Resultaat', 'Het resultaat vat alles samen: de besparing per jaar, de zonnepanelen, de batterij en de slimme sturing, en of het past op de bestaande aansluiting. Prijzen zijn in deze rondleiding onscherp gemaakt.',
      'Het <em>resultaat</em> in één oogopslag', [['Besparing, zon, batterij, sturing', 'check'], ['Past het op de aansluiting?', 'bord']], 'c-resultaat', [180, 410, 920, 413], U_EK, [0.02, 0.12, 0.96, 0.62], { bh: 823 });
    metScherm('Ontwerpkeuze', 'In de ontwerpkeuze wordt de combinatie concreet: welke panelen, hoeveel, welke omvormer en welke batterij. Alles komt automatisch uit de catalogus, met de datasheet erbij. Je kan elk onderdeel nog zelf kiezen.',
      'Concreet: <em>panelen, omvormer, batterij</em>', [['Onderdelen uit de catalogus', 'boek'], ['Datasheet bij elk onderdeel', 'doc'], ['Zelf aanpassen kan altijd', 'check']], 'c-ontwerpkeuze', [180, 120, 920, 703], U_EK, [0.02, 0.07, 0.96, 0.14], { bh: 823 });
    na(['Eén bron voor de klantgegevens', 'Gemeten profiel per kwartier', 'Rooster: alle combinaties', 'Heatmap en resultaat', 'Ontwerp uit de catalogus'],
      'Kort samengevat: Energie-Compas vertrekt van één bron voor de klantgegevens en van het gemeten profiel, rekent alle combinaties door in het rooster, en maakt een concreet ontwerp met onderdelen uit de catalogus. In deel vier wordt dat ontwerp een o-ferte.');
  }

  // ═══════════════════════════ DEEL 4 · COMPAS OFFERTE
  if (D.n === 4) {
    voor('Deel vier: van het ontwerp naar de o-ferte.');
    metScherm('Offertes van het dossier', 'Bovenaan de tab o-ferte zie je de stand van het project: factuur, ontwerpkeuze, de o-ferte van het ontkoppelbord, de gekozen o-ferte en de handtekening. Daaronder staan de o-fertes van het dosjee als kaarten. Elke variant krijgt een eigen nummer, een eigen prijs en een eigen laadplein. Op elke kaart zie je meteen de besparing, de terugverdientijd en de marge.',
      'Varianten als <em>offertekaarten</em>', [['Elke variant een eigen nummer', 'doc'], ['Kerncijfers op elke kaart', 'grafiek'], ['Variant hiervan: één klik', 'check']], 'c-offertekaarten', [180, 205, 920, 500], U_EK, [0.02, 0.48, 0.65, 0.52], { bh: 823 });
    metScherm('Laadplein per variant', 'Elke variant kan een eigen laadplein hebben. Je opent het laadplein vanop de kaart: soort voertuig, aantal laadbeurten per dag, het laadmoment, het vermogen en het tarief. De invoer van het dosjee blijft zoals ze is. Zo vergelijk je een o-ferte met en zonder snelladers.',
      'Een eigen <em>laadplein</em> per variant', [['Voertuigen, laadbeurten en vermogen', 'wagen'], ['Invoer van het dossier blijft', 'check']], 'c-laadplein', [180, 40, 920, 440], U_EK, [0.0, 0.25, 1.0, 0.55], { bh: 823 });
    metScherm('Offerte-studio', 'In de o-ferte-studio zie je per post de kostprijs en de verkoopprijs: panelen, omvormers, batterij, aansluiting, laadpalen en de recyclagebijdrage. Rechts staat de prijs voor de klant, met het advies volgens de methode en de totale marge. Je voegt extra kosten toe met één klik, zoals een hoogtewerker of een sleuf. In deze rondleiding zijn alle bedragen onscherp gemaakt.',
      'Prijs, marge en <em>extra kosten</em>', [['Kost en prijs per post', 'euro'], ['Advies volgens de methode', 'boek'], ['Marge op materiaal en werk, apart voor het bord', 'procent'], ['Extra kosten met één klik', 'check']], 'c-studio', [195, 205, 890, 618], U_EK, [0.6, 0.05, 0.39, 0.9], { bh: 823 });
    metScherm('Lastenboek ontkoppelbord', 'Voor het netontkoppelbord maakt Energie-Compas een gegevensblad: de aansluiting, het trafovermogen, de afstanden, de netstudie, de omvormers, het energiebeheer en de weigerschakelaar. Enkel wat de leverancier van het bord nodig heeft. Met één knop vraag je de o-ferte aan. Je volgt op met vinkjes en een herinnering.',
      'Het <em>gegevensblad</em> voor het bord', [['Enkel wat de bordenbouwer vraagt', 'doc'], ['Offerte aanvragen met één knop', 'mail'], ['Gevraagd, ontvangen, herinnering', 'check']], 'c-lastenboek', [200, 130, 880, 693], U_EK, [0.0, 0.0, 1.0, 0.08], { bh: 823 });
    metScherm('Definitieve offerte', 'Komt de o-ferte van het bord binnen, dan vul je het nummer, de configuratie, de prijs en de levertermijn in, en rekent de o-ferte meteen mee. In de definitieve o-ferte kies je de variant. De klantgegevens komen uit het dosjee, en de aankoopposten staan eronder, met wat er nog ontbreekt.',
      'Bordofferte verrekend, <em>definitieve offerte</em>', [['Prijs van het bord verrekend', 'bord'], ['Variant kiezen', 'check'], ['Klantgegevens uit het dossier', 'doc']], 'c-definitief', [200, 130, 880, 693], U_EK, [0.0, 0.03, 1.0, 0.47], { bh: 823 });
    metScherm('Offertes doorrekenen', 'Je kan ook o-fertes opladen, als pdf of als foto. Energie-Compas leest ze in, je kijkt de gegevens na, en elke o-ferte wordt doorgerekend met haar eigen prijs. Zo vergelijk je eerlijk.',
      'Elke offerte <em>doorgerekend</em>', [['Opladen als pdf of foto', 'doc'], ['Gegevens nakijken', 'check'], ['Rendement en terugverdientijd per offerte', 'grafiek']], 'c-offertes', [195, 440, 890, 383], U_EK, [0.02, 0.0, 0.96, 0.4], { bh: 823 });
    metScherm('Digitaal ondertekenen', 'Tot slot de handtekening. Je stuurt de klant een link. Hij bekijkt de o-ferte, kiest de opties, tekent met muis of vinger, en bevestigt met een code die per mail komt. Na de handtekening krijgen de adviseur en de installateur automatisch de bevestiging met de getekende pdf. Getekend op papier of per mail? Dat registreer je hier ook.',
      'Digitaal <em>ondertekenen</em>', [['Link, opties, handtekening', 'pen'], ['Bevestiging met code per mail', 'mail'], ['Getekende pdf automatisch verstuurd', 'check']], 'c-tekenen', [195, 265, 890, 420], U_EK, [0.02, 0.07, 0.96, 0.34], { bh: 823 });
    na(['Varianten als offertekaarten', 'Laadplein per variant', 'Studio: prijs, marge, extra kosten', 'Lastenboek ontkoppelbord', 'Digitaal ondertekenen'],
      'Kort samengevat: elke variant wordt een o-fertekaart met een eigen laadplein. In de studio zet je prijs en marge volgens de methode, het ontkoppelbord loopt via het lastenboek, en de klant tekent digitaal. In deel vijf bekijken we de rapporten en de documenten.');
  }

  // ═══════════════════════════ DEEL 5 · RAPPORTEN
  if (D.n === 5) {
    voor('Deel vijf: de rapporten en de documenten die bij een dosjee horen.');
    metScherm('Je documenten', 'In het resultaat staan alle documenten als tegels: je profiel verdient meer, de analyse op één blad, het energierapport, de gekozen o-ferte, het bankrapport en de investeringsaftrek. Die laatste gaat pas open na een bevestigde bestelling.',
      'Alle documenten als <em>tegels</em>', [['Analyse, energierapport, offerte', 'doc'], ['Bankrapport: lening en kasstroom', 'bank'], ['Investeringsaftrek na bestelling', 'slot']], 'c-documenten-tegels', [180, 520, 920, 260], U_EK, [0.02, 0.06, 0.96, 0.85], { bh: 823 });
    metScherm('Het pakket', 'In de tab documenten stel je het pakket samen dat naar de klant gaat. Alles wordt eerst gemaakt en op samenhang gecontroleerd. Pas daarna zie je wat er vertrekt, en beslis je zelf: versturen of annuleren. Het kostendetail gaat apart, enkel naar de adviseur, nooit in de mail met de documenten.',
      'Eerst <em>controleren</em>, dan versturen', [['Kies wat er meegaat', 'check'], ['Alles op samenhang gecontroleerd', 'check'], ['Kostendetail apart, enkel intern', 'slot'], ['Datasheets automatisch erbij', 'doc']], 'c-documenten', [180, 120, 920, 620], U_EK, [0.02, 0.83, 0.5, 0.1], { bh: 823 });
    metScherm('Analyse op één blad', 'De analyse op één blad vat het verhaal samen: wat we kregen, wat we doorrekenden, waar de stroom naartoe gaat, de gekozen combinatie en de financiering. Eén A4, klaar om te delen.',
      'De analyse op <em>één A4</em>', [['Wat we kregen en doorrekenden', 'grafiek'], ['Waar de stroom naartoe gaat', 'zon'], ['Gekozen combinatie en financiering', 'euro']], 'd-a4', [320, 45, 640, 480], 'energie-compas.eu/apps/ek-a4', null, { maxW: 620, right: 40 });
    metScherm('Energierapport', 'Het energierapport legt uit wat de o-ferte bouwt en wat ze oplevert: de zonnepanelen, de batterij, de laadpalen en de slimme sturing, met de investering, de besparing en de terugverdientijd. In de taal van de klant: Nederlands, Frans of Engels.',
      'Wat de offerte bouwt en <em>oplevert</em>', [['Installatie in vier tegels', 'check'], ['Investering, besparing, terugverdientijd', 'euro'], ['Nederlands, Frans of Engels', 'check']], 'd-rapport', [300, 150, 680, 520], 'energie-compas.eu/apps/klantrapport', null, { maxW: 600, right: 40 });
    metScherm('De offerte', 'De o-ferte zelf is een professioneel document in de huisstijl van de installateur. We tonen hier het demovoorbeeld. Op de voorpagina staan het project, de klant, de datum en de contactpersoon.',
      'De offerte in de <em>huisstijl</em> van de installateur', [['Voorpagina met project en klant', 'doc'], ['Geldigheid en contactpersoon', 'kalender']], 'o-cover', [386, 18, 508, 722], U_OF, null, { maxW: 470, right: 90 });
    metScherm('Offerte: de analyse', 'Daarna toont de o-ferte waarom deze combinatie: aangetoond door de analyse van Energie-Compas, met de besparing, de terugverdientijd, het rendement en de investeringsaftrek, en waar de besparing vandaan komt.',
      'Het voorstel, <em>aangetoond</em> door de analyse', [['Besparing en terugverdientijd', 'grafiek'], ['Waar de besparing vandaan komt', 'check'], ['Wat de analyse ook aantoont', 'check']], 'o-analyse', [386, 18, 508, 500], U_OF, null, { maxW: 560, right: 60 });
    metScherm('Offerte: onderdelen en prijs', 'Vervolgens de onderdelen en de prijs, per groep: zonne-energie, omvormers en opslag, netkoppeling en sturing, laadinfrastructuur, studie en keuring. Met de betalingsvoorwaarden en de jaarlijkse licentie voor het energiebeheer. De bedragen zijn hier onscherp.',
      'Onderdelen, prijs en <em>betaling</em>', [['Per groep, met kenmerken', 'doc'], ['Betalingsvoorwaarden', 'euro'], ['Licentie energiebeheer apart', 'check']], 'o-prijs', [386, 18, 508, 600], U_OF, null, { maxW: 560, right: 60 });
    metScherm('Offerte: stap voor stap', 'De o-ferte toont ook het project stap voor stap: van ondertekening tot oplevering, met wat de klant bij elke stap ontvangt en de mijlpalen voor de betaling. Zo weet de klant waar hij aan toe is.',
      'Het project, <em>stap voor stap</em>', [['Van handtekening tot oplevering', 'kalender'], ['Wat de klant bij elke stap krijgt', 'check'], ['Mijlpalen voor de betaling', 'euro']], 'o-stappen', [386, 18, 508, 520], U_OF, null, { maxW: 560, right: 60 });
    L.push({ titel: 'Bank en investeringsaftrek', tekst: 'Twee documenten helpen de klant beslissen en financieren. Het bankdosjee toont de lening, de aflossing en de kasstroom in drie scenario\'s. En na de bevestigde bestelling volgt de energiestudie met het sjabloon voor de verhoogde investeringsaftrek.',
      html: basis(`${ey(D.kort)}<h1 style="font-size:30px">Financieren en <em>fiscaal voordeel</em></h1>
        <div style="display:flex;gap:14px;margin-top:22px">
          <div class="kaart" style="flex:1"><div style="display:flex;gap:10px;align-items:center">${ic('bank', 26, GROEN, 2)}<b style="font-size:17px">Bankdossier</b></div><div style="font-size:14px;color:#cdd6e3;margin-top:8px;line-height:1.45">Lening, aflossing en kasstroom in drie scenario's.</div></div>
          <div class="kaart" style="flex:1"><div style="display:flex;gap:10px;align-items:center">${ic('procent', 26, GROEN, 2)}<b style="font-size:17px">Investeringsaftrek</b></div><div style="font-size:14px;color:#cdd6e3;margin-top:8px;line-height:1.45">Energiestudie en sjabloon, na de bevestigde bestelling.</div></div></div>`, { AB, bg: 'w10-do', breed: 640, merkTekst: merk }) });
    na(['Documenten als tegels', 'Eerst controleren, dan versturen', 'A4, energierapport en offerte', 'Bankdossier en investeringsaftrek'],
      'Kort samengevat: alle documenten staan klaar als tegels, het pakket wordt gecontroleerd voor het vertrekt, en de klant krijgt de analyse op één blad, het energierapport, de o-ferte, het bankdosjee en de stukken voor de investeringsaftrek. In het laatste deel bekijken we de catalogus.');
  }

  // ═══════════════════════════ DEEL 6 · CATALOGUS
  if (D.n === 6) {
    voor('Deel zes, het laatste: de catalogus in detail.');
    metScherm('De catalogus', 'De catalogus bevat alle onderdelen van de installateur: panelen, omvormers, batterijen, borden, laadpalen en werk. Bovenaan zie je hoeveel items er zijn, hoeveel met een datasheet, met prestaties en met garantie. Je zoekt op naam, type of merk, en je filtert per groep of kostcategorie.',
      'Alle onderdelen, <em>één catalogus</em>', [['Zoeken en filteren per groep', 'check'], ['Datasheets, prestaties en garanties', 'doc'], ['Inkoop, opslag en verkoop per item', 'euro']], 'k-lijst', [20, 70, 1240, 753], U_KAT, [0.0, 0.43, 1.0, 0.1], { maxW: 660, bh: 823 });
    metScherm('Een item', 'Klik je op een item, dan zie je de prijs, de datasheet, de belangrijkste prestaties en de garantie. De prestaties zijn met tekstherkenning uit de datasheet van de fabrikant gehaald. De datasheet blijft de referentie.',
      'Prijs, datasheet, <em>prestaties</em>, garantie', [['Prestaties uit de datasheet', 'doc'], ['Garantie van de fabrikant', 'check'], ['Wijzigingen per item zichtbaar', 'boek']], 'k-item', [720, 0, 560, 767], U_KAT, [0.03, 0.0, 0.96, 0.13], { maxW: 470 });
    metScherm('Bewerken en logboek', 'Een item is standaard vergrendeld, zodat niets per ongeluk wijzigt. Wie het recht heeft, ontgrendelt het, past de naam, de prijs of de prestaties aan, en vergrendelt het weer bij het bewaren. Elke wijziging komt in het logboek: wie, wanneer, wat het was en wat het werd.',
      'Ontgrendelen, wijzigen, <em>gelogd</em>', [['Standaard vergrendeld', 'slot'], ['Ontgrendelen om te wijzigen', 'open'], ['Elke wijziging in het logboek', 'boek']], 'k-bewerken', [720, 0, 560, 767], U_KAT, [0.03, 0.06, 0.96, 0.07], { maxW: 470 });
    L.push({ titel: 'Wie ziet wat', tekst: 'Niet iedereen ziet hetzelfde. Wie binnenkomt, ziet enkel de catalogus van zijn eigen bedrijf. Verkopers zien de verkoopprijzen. Inkoopprijzen en marges zijn enkel zichtbaar voor de aangeduide personen, en enkel zij kunnen een item bewerken.',
      html: basis(`${ey(D.kort)}<h1 style="font-size:30px">Wie ziet <em>wat</em></h1>
        <div style="display:flex;gap:12px;margin-top:22px">
          <div class="kaart" style="flex:1"><div style="display:flex;gap:9px;align-items:center">${ic('mensen', 24, GROEN, 2)}<b style="font-size:16px">Iedereen</b></div><div style="font-size:13.5px;color:#cdd6e3;margin-top:8px;line-height:1.45">Enkel de catalogus van het eigen bedrijf, met verkoopprijzen.</div></div>
          <div class="kaart" style="flex:1;border-color:rgba(5,176,80,.6)"><div style="display:flex;gap:9px;align-items:center">${ic('slot', 24, GROEN, 2)}<b style="font-size:16px">Inkoop en marges</b></div><div style="font-size:13.5px;color:#cdd6e3;margin-top:8px;line-height:1.45">Enkel aangeduide personen. Zij kunnen items bewerken.</div></div></div>`, { AB, bg: 'kmo-transitie-3', breed: 640, merkTekst: merk }) });
    const m = [['boek', 'Catalogus', 'inkoop per item'], ['procent', 'Methode', 'opslag per groep'], ['euro', 'Advies', 'prijs voor de klant'], ['pen', 'Studio', 'jij beslist']];
    L.push({ titel: 'Van catalogus naar prijs', tekst: 'De catalogus werkt samen met de methode. De methode zet de inkoop om in een adviesprijs, per groep onderdelen. In de o-ferte-studio zie je dat advies, en jij beslist: volgen, of aanpassen met korting of extra kosten. Zo is elke o-ferte consequent, en toch op maat.',
      html: basis(`${ey(D.kort)}<h1 style="font-size:30px">Van catalogus naar <em>prijs</em></h1>${flow(m, -1)}<div class="sub" style="margin-top:18px">Consequent volgens de methode, toch op maat.</div>`, { AB, breed: BW, css: '.pn{padding:40px 50px}', merkTekst: merk }) });
    na(['Alle onderdelen in één catalogus', 'Prestaties uit de datasheets', 'Vergrendeld, bewerken met logboek', 'Ieder ziet enkel zijn bedrijf', 'Methode: van inkoop naar adviesprijs'],
      'Kort samengevat: de catalogus bundelt alle onderdelen met hun datasheets, prestaties en garanties, wijzigingen worden gelogd, ieder ziet enkel zijn eigen bedrijf, en de methode maakt van de inkoop een adviesprijs.');
    L.push({ titel: 'Slot', tekst: 'Dat was de rondleiding, van het bezoek tot Energie-Compas. Je vindt de video en de links naar het Energie-Bezoek en Energie-Compas op de pagina die je kreeg. Vragen of ideeën? Laat het ons weten. De stem in deze video is gemaakt met AI.', eind: true,
      html: basis(`${ey('Van bezoek tot Compas')}<h1 style="font-size:34px">Bedankt voor het kijken</h1>
        <div class="sub">Herbekijk een deel wanneer je wil: elk blok staat apart op de pagina.</div>
        <div style="display:flex;gap:18px;align-items:center;margin-top:22px">${qr ? `<img src="${qr}" style="width:150px;height:150px;border-radius:10px;background:#fff;padding:6px">` : ''}
          <div style="font-size:14px;line-height:1.6;color:#dfe6f0"><b style="color:#fff">De rondleiding</b><br>${esc((link || '').replace(/^https?:\/\//, ''))}<br><br><b style="color:#fff">Energie-Compas</b><br>www.energie-compas.eu</div></div>
        <div style="font-size:12px;color:#8fa0b8;margin-top:18px">Stem gegenereerd met AI · Fluctus.net CVSO</div>`, { AB, bg: 'w12-di', breed: 640, merkTekst: merk }) });
  }
  return L;
}

module.exports = { beelden, DELEN, BW, BH };
