'use strict';
// Gedeelde bouwstenen voor de uitlegvideo's in het perspectief Energie-Bezoek (ewb.js v1.8.0, Johan 01-12-2026):
// smartphone-app Energie-Bezoek → Energie-Compas → ontwerp met verantwoordelijkheid voor implementatie en exploitatie
// (ECS Power, EME, Voltmaster, Elindus). Gebruikt door uitleg-flows.js, uitleg-partners.js en uitleg-leadgen.js.
//
// Schermafbeeldingen: fluctus-web public/ec-img/uitleg-eb/raw-0N-*.jpg (1512×767, genomen 01-12-2026 in de live app met
// gestubde projectcalls: geen dossier aangemaakt; projectnummer en projectenlijst = DEMO; straatnaam gemaskeerd). De app-kolom
// staat op x 555–958 (403 px breed); gsm() snijdt die uit met CSS (geen aparte uitsneden nodig).
// Cijfers in beeld en tekst = die demo (site in Kortrijk): 760 kWp · 642 MWh; 13 → 26 wagens; € 8,04 → € 3,50 per 100 km;
// € 223 → € 131 per MWh (−41 %); −€ 5,30 per 100 km als alle besparing naar de km gaat (CREG € 6,45); rendement 22,2 %; terugverdientijd 5,5 jaar; aansluiting 20 → 35 kVA, laadpalen 176 → 352 kW.

const GROEN = '#05B050', NAVY = '#101a30';
const esc = s => String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const D = { pid: 'FLX-2B7-K4QD', kwp: '760', mwh: '642', wagens0: 13, wagens3: 26, km0: '8,04', km1: '3,50', mwh0: '223', mwh1: '131', mwhPct: '41',
  kmNeg: '5,30', creg: '6,45', rend: '22,2', tvt: '5,5', aansl0: 20, aansl3: 35, palen0: 176, palen3: 352 };

const IC = {
  check: '<path d="M5 12l5 5 9-10"/>',
  pijl: '<path d="M5 12h14M13 6l6 6-6 6"/>',
  mail: '<rect x="3" y="5" width="18" height="14" rx="2"/><path d="M3 7l9 6 9-6"/>',
  stabiel: '<path d="M12 3l8 3v6c0 5-3.5 8-8 9-4.5-1-8-4-8-9V6z"/><path d="M8.5 12l2.5 2.5 4.5-5"/>',
  euro: '<path d="M17 6.5A7 7 0 1 0 17 17.5"/><path d="M4 10h9M4 14h9"/>',
  wagen: '<path d="M3 13l2-5h14l2 5v4H3z"/><circle cx="7.5" cy="17" r="1.6"/><circle cx="16.5" cy="17" r="1.6"/>',
  bouw: '<path d="M3 21h18M5 21V9l7-5 7 5v12"/><path d="M9 21v-6h6v6"/>',
  bord: '<rect x="5" y="3" width="14" height="18" rx="1.5"/><path d="M9 7h6M9 11h6M9 15h3"/>',
  sturing: '<path d="M4 6h10M18 6h2M4 12h4M12 12h8M4 18h12"/><circle cx="16" cy="6" r="2"/><circle cx="10" cy="12" r="2"/><circle cx="18" cy="18" r="2"/>',
  bliksem: '<path d="M13 2L4 14h7l-1 8 9-12h-7z"/>',
  kompas: '<circle cx="12" cy="12" r="9"/><path d="M15.5 8.5l-2 5-5 2 2-5z"/>',
  gsm: '<rect x="7" y="2" width="10" height="20" rx="2"/><path d="M11 18h2"/>',
  tel: '<path d="M5 4h4l2 5-2.5 1.5a11 11 0 0 0 5 5L15 13l5 2v4a2 2 0 0 1-2 2A16 16 0 0 1 3 6a2 2 0 0 1 2-2"/>',
  zon: '<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/>'
};
const ic = (k, s = 22, kl = '#fff', w = 1.8) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="${kl}" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round">${IC[k]}</svg>`;

// Smartphonekader met een uitsnede van de app-kolom. mk = [x, y, b, h] in fracties van de uitsnede (groene markering).
const KOL = { x0: 555, w: 403, h: 767, bw: 1512, bh: 767 };
// v1.9.0: schermen van 01-12 namiddag (1280×823 venster, kolom x 438–842)
const KOLS = { 'raw-10-start': { x0: 438, w: 404, bw: 1280, bh: 823 }, 'raw-11-merk': { x0: 438, w: 404, bw: 1280, bh: 823 }, 'raw-07-cabine': { x0: 438, w: 404, bw: 1280, bh: 823 }, 'raw-08-laden-ms': { x0: 438, w: 404, bw: 1280, bh: 823 }, 'raw-09-conclusie-batt': { x0: 438, w: 404, bw: 1280, bh: 823 } };
function gsm(AB, naam, mk, o = {}) {
  const K = Object.assign({}, KOL, KOLS[naam] || {});
  const H = o.h || 540, s = H / K.h, W = Math.round(K.w * s);
  const m = mk ? `<div style="position:absolute;left:${Math.round(mk[0] * W) - 3}px;top:${Math.round(mk[1] * H) - 3}px;width:${Math.round(mk[2] * W) + 6}px;height:${Math.round(mk[3] * H) + 6}px;border:3px solid ${GROEN};border-radius:9px;box-shadow:0 0 0 9999px rgba(1,4,9,.30),0 0 18px rgba(5,176,80,.75)"></div>` : '';
  const pos = o.left != null ? `left:${o.left}px` : `right:${o.right != null ? o.right : 120}px`;
  return `<div style="position:absolute;${pos};top:50%;transform:translateY(-50%);padding:9px;border-radius:36px;background:#0b0f14;box-shadow:0 22px 60px rgba(0,0,0,.55),0 0 0 2px #2c3644">
    <div style="position:relative;width:${W}px;height:${H}px;border-radius:28px;overflow:hidden;background:#fff">
      <img src="${AB}/ec-img/uitleg-eb/${naam}.jpg" style="position:absolute;left:${-Math.round(K.x0 * s)}px;top:0;width:${Math.round(K.bw * s)}px;height:${Math.round(K.bh * s)}px;max-width:none">${m}</div></div>`;
}

// Gsm met de mail die de app klaarzet (naar de boekhouder, dossier@ in cc) — HTML-nabootsing van de mail-app.
function gsmMail(o = {}) {
  const H = o.h || 540, W = Math.round(H * 0.525);
  const rij = (k, v) => `<div style="display:flex;gap:6px;padding:7px 12px;border-bottom:1px solid #e6e8ec;font-size:11.5px"><span style="color:#8a94a6;flex:none">${k}</span><span style="color:#1d2433;font-weight:500">${v}</span></div>`;
  const pos = o.left != null ? `left:${o.left}px` : `right:${o.right != null ? o.right : 120}px`;
  return `<div style="position:absolute;${pos};top:50%;transform:translateY(-50%);padding:9px;border-radius:36px;background:#0b0f14;box-shadow:0 22px 60px rgba(0,0,0,.55),0 0 0 2px #2c3644">
    <div style="width:${W}px;height:${H}px;border-radius:28px;overflow:hidden;background:#fff;font-family:Arial,sans-serif;display:flex;flex-direction:column">
      <div style="padding:22px 12px 10px;display:flex;justify-content:space-between;align-items:center;border-bottom:1px solid #e6e8ec"><span style="color:#2f6fde;font-size:12px">Annuleer</span><b style="font-size:13px;color:#1d2433">Nieuw bericht</b><span style="width:26px;height:26px;border-radius:50%;background:#2f6fde;display:flex;align-items:center;justify-content:center">${ic('pijl', 14, '#fff', 2.6)}</span></div>
      ${rij('Aan:', 'boekhouder@klant.be')}${rij('Cc:', 'dossier@energie-compas.eu')}${rij('Onderwerp:', `Afrekeningsfacturen voor analyse — ${D.pid}`)}
      <div style="padding:12px;font-size:11.5px;line-height:1.5;color:#1d2433">Beste,<br><br>Mogen wij u vragen om de laatste <b>afrekeningsfactuur</b> voor elektriciteit van dit adres door te sturen? Graag zowel de afname als, indien van toepassing, de injectie (zonnepanelen). Een jaarafrekening of een maandafrekening, <b>geen voorschotfactuur</b>.<br><br>Antwoord gewoon op deze mail (allen beantwoorden) met de facturen als PDF in bijlage.<br><br>Met vriendelijke groeten</div></div></div>`;
}

// Kaartje met de melding die de adviseur krijgt (mail + WhatsApp).
function meldingen() {
  const k = (kop, rgl, kl, icon) => `<div style="background:#fff;border-radius:14px;padding:12px 14px;color:#1d2433;font-family:Arial,sans-serif;box-shadow:0 14px 34px rgba(0,0,0,.45);border-left:5px solid ${kl}">
    <div style="display:flex;gap:8px;align-items:center;font-size:11px;color:#6b778c;font-weight:700;letter-spacing:.5px">${icon}${kop}</div>${rgl}</div>`;
  const r = (t, b = false) => `<div style="font-size:12.5px;line-height:1.45;margin-top:4px;${b ? 'font-weight:700' : ''}">${t}</div>`;
  return `<div style="position:absolute;right:60px;top:50%;transform:translateY(-50%);width:380px;display:flex;flex-direction:column;gap:14px">
    ${k('MAIL · ENERGIE-COMPAS', r(`Afrekening ontvangen — ${D.pid}`, true) + r('Registraties: jaar 1 tot 4 · 760 kWp · 13 → 26 wagens') + r('Factuur: ontvangen · Mandaat: aangevraagd · Profiel: wacht') + r('<span style="color:#2f6fde">Bezoek opnieuw openen</span> · <span style="color:#2f6fde">Dossier in Energie-Compas</span>'), GROEN, ic('mail', 14, '#6b778c', 2))}
    ${k('WHATSAPP', r(`Mandaat actief — ${D.pid}`, true) + r('Factuur: ontvangen · Mandaat: actief') + r('<span style="color:#2f6fde">Open het bezoek ›</span>'), '#25d366', ic('gsm', 14, '#6b778c', 2))}
    ${k('MAIL · ENERGIE-COMPAS', r(`Analyse klaar — ${D.pid}`, true) + r('Kwartierprofiel geladen en nagekeken'), '#5b9bd5', ic('mail', 14, '#6b778c', 2))}</div>`;
}

// De drie bewijzen (en/of): stabiliteit · €/MWh · €/100 km.
function bewijzen() {
  const b = (k, kop, groot, sub, kl) => `<div class="kaart" style="flex:1;padding:18px 16px;border-color:${kl}">
    <div style="width:46px;height:46px;border-radius:12px;background:rgba(5,176,80,.16);display:flex;align-items:center;justify-content:center">${ic(k, 26, GROEN, 2)}</div>
    <div style="font-size:15px;font-weight:700;margin-top:12px">${kop}</div>
    <div class="n" style="font-size:26px;font-weight:800;margin-top:6px;color:#fff;line-height:1.1">${groot}</div>
    <div style="font-size:12.5px;color:#b9c4d6;margin-top:6px;line-height:1.4">${sub}</div></div>`;
  const en = `<div style="align-self:center;font-size:13px;font-weight:700;color:${GROEN};letter-spacing:1px">EN/OF</div>`;
  return `<div style="display:flex;gap:12px;margin-top:24px;align-items:stretch">
    ${b('stabiel', 'Stabiliteit', `${D.aansl3} kVA`, `aansluiting volstaat ook met ${D.wagens3} wagens, slim gestuurd`, 'rgba(5,176,80,.55)')}${en}
    ${b('euro', 'Betere € per MWh', `€ ${D.mwh0} → € ${D.mwh1}`, `stroom met zon en slim sturen (−${D.mwhPct} %)`, 'rgba(5,176,80,.55)')}${en}
    ${b('wagen', 'Betere km-kost', `€ ${D.km0} → € ${D.km1}`, 'per 100 km, met slim sturen en eigen zonnestroom', 'rgba(5,176,80,.55)')}</div>`;
}

// Het team dat implementatie en exploitatie draagt.
const TEAM = [
  ['kompas', 'Energie-Compas', 'analyse, ontwerp en opvolging'],
  ['bouw', 'ECS Power', 'installatie en onderhoud'],
  ['bord', 'EME', 'het bord: eendraadschema en datasheets'],
  ['sturing', 'Voltmaster', 'de sturing, met SLA'],
  ['bliksem', 'Elindus', 'de levering: spot en onbalans']
];
function team(o = {}) {
  return `<div style="display:flex;flex-direction:column;gap:9px;margin-top:${o.mt != null ? o.mt : 20}px">${TEAM.map(([k, n, t]) => `<div style="display:flex;gap:12px;align-items:center;background:rgba(255,255,255,.06);border:1px solid rgba(255,255,255,.13);border-radius:12px;padding:9px 14px">
    <span style="flex:none;width:34px;height:34px;border-radius:9px;background:rgba(5,176,80,.16);display:flex;align-items:center;justify-content:center">${ic(k, 20, GROEN, 2)}</span>
    <span style="font-size:15.5px;font-weight:700;min-width:142px">${n}</span><span style="font-size:13.5px;color:#cdd6e3">${t}</span></div>`).join('')}</div>`;
}
const poweredBy = () => `<div style="display:flex;align-items:center;gap:14px;margin-top:20px;flex-wrap:wrap"><span style="font-size:11px;letter-spacing:2px;color:#8193ad;font-weight:600">POWERED BY</span>${['Energie-Compas', 'ECS Power', 'EME', 'Voltmaster', 'Elindus'].map(n => `<span style="font-weight:700;font-size:14px;color:#fff">${n}</span>`).join('')}</div>`;

// Groeipad Y1–Y4 in Energie-Compas.
function groeipad() {
  const j = (n, w) => `<div style="flex:1;text-align:center"><div style="width:44px;height:44px;border-radius:50%;margin:0 auto;background:${GROEN};display:flex;align-items:center;justify-content:center;font-weight:800;font-size:16px;box-shadow:0 0 0 6px rgba(5,176,80,.18)">Y${n}</div><div class="kaart" style="margin-top:14px;padding:10px 8px"><div style="font-size:12px;color:#9fb0c8;letter-spacing:1px;font-weight:600">PROJECT</div><div style="font-size:14px;font-weight:600;margin-top:2px">${w}</div></div></div>`;
  return `<div style="position:relative;margin-top:26px"><div style="position:absolute;left:12%;right:12%;top:21px;height:3px;background:linear-gradient(90deg,${GROEN},rgba(5,176,80,.35))"></div>
    <div style="display:flex;gap:12px;position:relative">${j(1, `${D.wagens0} wagens`)}${j(2, '18 wagens')}${j(3, '23 wagens')}${j(4, `${D.wagens3} wagens`)}</div></div>`;
}

module.exports = { D, GROEN, NAVY, esc, ic, gsm, gsmMail, meldingen, bewijzen, team, TEAM, poweredBy, groeipad };
