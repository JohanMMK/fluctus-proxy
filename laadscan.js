'use strict';
// ============================================================================
// laadscan.js — LADEN ZONDER FACTUUR voor de Zonnescan-app (v1.0.0, 30-11-2026, Johan)
// Wagenpark (personenwagen / bestelwagen / vrachtwagen × jaar 1–4), per type laden 's nachts (18–06 u) of overdag (08–16 u),
// laaddagen = werkdagen (ma–vr) in het marktvenster van de voorbije 12 maanden. Per kwartier, per laaddag:
//   ZONDER STURING  — elke wagen laadt bij aankomst aan vol laadvermogen tot zijn dagbehoefte binnen is.
//   MET STURING     — binnen het laadvenster de goedkoopste spotkwartieren (day-ahead), netafname begrensd op de
//                     minimale aansluiting. Geen onbalans (Johan): enkel energy arbitrage op de spotmarkt.
//   MET STURING+PV  — eerst de zonnestroom van het eigen dak (achter de meter, zonder ander verbruik op de site),
//                     dan de goedkoopste spotkwartieren. Zonnestroom die naar de wagen gaat kost wat ze aan injectie
//                     had opgebracht (spot − afslag, nooit < 0).
// Netafname = spot + opslag + vergroening + GSC + WKK + nettarief per MWh + accijns (tariefkaart DNB via de postcode, excl. btw)
//   + capaciteit: hoogste kwartierpiek × maandpiektarief (€/kW/jaar) waar die bestaat.
// MINIMALE AANSLUITING = jaarenergie ÷ (8760 u × loadfactor 30 %; logistiek 70 %), maar minstens wat de laadvensters vragen.
// ============================================================================
const VERSIE = '1.0.0';
const TYPES = ['personenwagen', 'bestelwagen', 'vrachtwagen'];
const VENSTER = { nacht: { start: 18, duur: 12 }, dag: { start: 8, duur: 8 } };
const STD = { personenwagen: { kwhkm: 0.16, kmjaar: 15000, laadverm_kw: 11, diesel_l100: 6.5 },
              bestelwagen:   { kwhkm: 0.28, kmjaar: 25000, laadverm_kw: 22, diesel_l100: 9 },
              vrachtwagen:   { kwhkm: 1.10, kmjaar: 60000, laadverm_kw: 150, diesel_l100: 30 } };

function num(x, lo, hi, d) { const v = +x; return isFinite(v) ? Math.max(lo, Math.min(hi, v)) : d; }

// invoer: { vloot:{type:[y1..y4]}, venster:{type:'dag'|'nacht'}, logistiek:bool|null, pv:{mwh}|null, km:{type:km/jaar}? }
// ctx: { markt, evTypes:[…], diesel_eur_l, tarief (o.tarief zoals bl-ruimte) | null, tariefVar, afslag }
function bereken(invoer, ctx) {
  const M = ctx.markt;
  if (!M || !Array.isArray(M.spot_q) || M.spot_q.length < 96 * 28 || !M.van) throw new Error('geen marktdata');
  const spot = M.spot_q, N = spot.length, van = Date.parse(String(M.van).slice(0, 10) + 'T00:00:00Z');
  const sn = Array.isArray(M.solar_norm) && M.solar_norm.length === 35040 ? M.solar_norm : null;
  const ev = {}; (ctx.evTypes || []).forEach(t => { if (t && t.key) ev[t.key] = t; });
  const P = {};
  TYPES.forEach(k => { const e = ev[k] || {}, s = STD[k];
    P[k] = { kwhkm: +e.kwhkm > 0 ? +e.kwhkm : s.kwhkm, kmjaar: num(invoer.km && invoer.km[k], 1000, 500000, +e.kmjaar > 0 ? +e.kmjaar : s.kmjaar),
             kw: +e.laadverm_kw > 0 ? +e.laadverm_kw : s.laadverm_kw, diesel_l100: +e.diesel_l100 > 0 ? +e.diesel_l100 : s.diesel_l100 }; });
  const vloot = {}, venster = {};
  TYPES.forEach(k => { const a = (invoer.vloot && invoer.vloot[k]) || []; vloot[k] = [0, 1, 2, 3].map(i => Math.round(num(a[i], 0, 5000, 0)));
    venster[k] = (invoer.venster && invoer.venster[k] === 'dag') ? 'dag' : (invoer.venster && invoer.venster[k] === 'nacht') ? 'nacht' : (k === 'personenwagen' ? 'dag' : 'nacht'); });
  const logistiek = invoer.logistiek == null ? vloot.vrachtwagen.some(n => n > 0) : !!invoer.logistiek;
  const LF = logistiek ? 0.70 : 0.30;
  // laaddagen = werkdagen in het marktvenster
  const nDag = Math.floor(N / 96), laaddagen = [];
  for (let d = 0; d < nDag; d++) { const w = new Date(van + d * 864e5).getUTCDay(); if (w >= 1 && w <= 5) laaddagen.push(d); }
  const LD = laaddagen.length || 1;
  // PV per kwartier (kWh) uit de typische zonnecurve (kalender 2025) × MWh/jaar
  const pvMwh = invoer.pv && +invoer.pv.mwh > 0 ? +invoer.pv.mwh : 0;
  let pvQ = null, pvTot = 0;
  if (pvMwh > 0 && sn) {
    let s = 0; for (let i = 0; i < 35040; i++) s += +sn[i] || 0;
    const mdag = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
    pvQ = new Float64Array(N);
    for (let i = 0; i < N; i++) { const d = new Date(van + i * 9e5), idx = (mdag[d.getUTCMonth()] + d.getUTCDate() - 1) * 96 + Math.floor((d.getUTCHours() * 60 + d.getUTCMinutes()) / 15);
      pvQ[i] = idx < 35040 ? (+sn[idx] || 0) / (s || 1) * pvMwh * 1000 * (35040 / N) : 0; pvTot += pvQ[i]; }
  }
  const afslag = +ctx.afslag > 0 ? +ctx.afslag : 11;
  const jaren = [];
  for (let y = 0; y < 4; y++) {
    const W = {};   // per venster: energie per laaddag (kWh) en laadvermogen (kW)
    let wagens = 0, km = 0, kwh = 0, diesel = 0;
    TYPES.forEach(k => { const n = vloot[k][y]; if (!n) return; const t = P[k], e = n * t.kmjaar * t.kwhkm, w = venster[k];
      W[w] = W[w] || { E: 0, C: 0 }; W[w].E += e / LD; W[w].C += n * t.kw;
      wagens += n; km += n * t.kmjaar; kwh += e; diesel += n * t.kmjaar * t.diesel_l100 / 100 * (+ctx.diesel_eur_l || 1.58); });
    if (!wagens) { jaren.push({ jaar: y + 1, wagens: 0 }); continue; }
    // minimale aansluiting: loadfactor-regel, minstens wat elk venster vraagt (+10 %)
    let nodig = 0; for (const w in W) nodig = Math.max(nodig, W[w].E / VENSTER[w].duur * 1.1);
    const lfKw = kwh / (8760 * LF), aansl = Math.ceil(Math.max(lfKw, nodig) / 5) * 5;
    const tv = ctx.tariefVar ? ctx.tariefVar(ctx.tarief, kwh / 1000) : null, varMwh = tv ? tv.totaal : (+ctx.var_eur_mwh_std || 120);
    const mp = ctx.tarief && +ctx.tarief.mp_eur_kw > 0 ? +ctx.tarief.mp_eur_kw : 0;
    const R = { dom: { net: 0, kost: 0, piek: 0 }, slim: { net: 0, kost: 0, piek: 0 }, pv: { net: 0, kost: 0, piek: 0, pvKwh: 0 } };
    const pvRest = pvQ ? Float64Array.from(pvQ) : null;
    for (const d of laaddagen) {
      for (const w in W) {
        const v = VENSTER[w], E = W[w].E, C = W[w].C, q0 = d * 96 + v.start * 4, qs = [];
        for (let k = 0; k < v.duur * 4; k++) { const q = q0 + k; if (q < N) qs.push(q); }
        if (!qs.length) continue;
        // zonder sturing: vol vermogen vanaf aankomst
        let rest = E;
        for (const q of qs) { if (rest <= 1e-9) break; const e = Math.min(C / 4, rest); rest -= e; R.dom.net += e; R.dom.kost += e * (spot[q] + varMwh) / 1000; R.dom.piek = Math.max(R.dom.piek, e * 4); }
        // met sturing: goedkoopste kwartieren, netafname ≤ aansluiting
        const cap = Math.min(C, aansl), volg = qs.slice().sort((a, b) => spot[a] - spot[b]);
        rest = E;
        for (const q of volg) { if (rest <= 1e-9) break; const e = Math.min(cap / 4, rest); rest -= e; R.slim.net += e; R.slim.kost += e * (spot[q] + varMwh) / 1000; R.slim.piek = Math.max(R.slim.piek, e * 4); }
        // met sturing + PV: eerst zon (achter de meter), dan de goedkoopste kwartieren
        rest = E; const gebruikt = new Map();
        if (pvRest) for (const q of qs) { if (rest <= 1e-9) break; const e = Math.min(C / 4, pvRest[q], rest); if (e <= 0) continue; pvRest[q] -= e; rest -= e; gebruikt.set(q, e);
          R.pv.pvKwh += e; R.pv.kost += e * Math.max(0, spot[q] - afslag) / 1000; }
        for (const q of volg) { if (rest <= 1e-9) break; const ruimte = Math.min(cap / 4, C / 4 - (gebruikt.get(q) || 0)); if (ruimte <= 0) continue; const e = Math.min(ruimte, rest); rest -= e;
          R.pv.net += e; R.pv.kost += e * (spot[q] + varMwh) / 1000; R.pv.piek = Math.max(R.pv.piek, e * 4); }
      }
    }
    const jf = 35040 / N;   // venster ≠ precies een jaar → per jaar
    const cap = (p) => Math.round(p * mp);
    const uit = (r) => { const kost = r.kost * jf + cap(r.piek); return { eur_jaar: Math.round(kost), eur_100km: km > 0 ? Math.round(kost / km * 100 * 100) / 100 : null, piek_kw: Math.round(r.piek), capaciteit_eur: cap(r.piek) }; };
    const o = { jaar: y + 1, wagens, km: Math.round(km), mwh: Math.round(kwh / 100) / 10, aansluiting_kva: aansl, aansluiting_lf_kw: Math.round(lfKw), loadfactor: LF,
      laadvermogen_kw: Math.round(Object.keys(W).reduce((s, w) => s + W[w].C, 0)),
      zonder: uit(R.dom), sturing: uit(R.slim), diesel_eur_jaar: Math.round(diesel), var_eur_mwh: Math.round(varMwh * 10) / 10 };
    if (pvQ) { o.pv = uit(R.pv); o.pv_km_pct = kwh > 0 ? Math.round(R.pv.pvKwh * jf / kwh * 100) : 0; o.pv_net_pct = pvTot > 0 ? Math.round((1 - R.pv.pvKwh / pvTot) * 100) : null; o.pv_mwh_laden = Math.round(R.pv.pvKwh * jf / 100) / 10; }
    jaren.push(o);
  }
  return { versie: VERSIE, logistiek, loadfactor: LF, laaddagen: Math.round(LD * 35040 / N), vensters: VENSTER, types: P, venster, vloot, pv_mwh: pvMwh || null,
    periode: { van: M.van, tot: M.tot }, tarief: ctx.tarief ? { dnb: ctx.tarief.dnb, spanning: ctx.tarief.spanning, mp_eur_kw: Math.round((+ctx.tarief.mp_eur_kw || 0) * 100) / 100 } : null,
    tarief_geschat: !!ctx.tarief_geschat, jaren };
}
module.exports = { bereken, TYPES, VENSTER, STD, VERSIE };
