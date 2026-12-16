'use strict';

/**
 * Fluctus Simulator — BaseCase factuur-extractie
 * ===============================================
 * Module: factuur/extract.js
 * Versie: 1.6.0 (2026-10-10) — ALLE EAN'S (Johan): (1) prompt: scan ELKE pagina (ook bijlagen/overzichten per aansluiting,
 *   collectieve facturen) en lijst ELKE EAN; (2) eanNrs die niet in eanBlokken zitten worden nu WEL toegevoegd (vroeger
 *   enkel als eanBlokken leeg was) met _rol_bron 'eanNrs'; (3) deterministische PDF-tekstscan (zlib-inflate van de
 *   content-streams, GS1-controlecijfer) vult ontbrekende EAN's aan (_rol_bron 'pdf_scan'); (4) dedup op 18 cijfers;
 *   (5) aansluitingen-telling eanAansluitingen {afname, injectie, gas, zeker_afname, zeker_injectie} voor de splits-check.
 * Versie: 1.6.4 (2026-12-16) — TARIEFJAAR 2027 (Johan): TARIEVEN_REFERENTIEJAAR 2025 → 2027. data/tarieven.json draait voor
 *   Vlaanderen op de VNR-tarieflijsten 2027 (Wallonie/Brussel nog 2026). Een factuur uit 2026 telt als 'aangrenzend_jaar'
 *   (RE blijft vertrouwd); een factuur volledig in 2025 is nu 'ander_tariefjaar' (RE niet vertrouwd, enkel vlag).
 * Versie: 1.6.3 (2026-12-10) — AFGEKAPT ANTWOORD (Johan): uploads met veel inhoud faalden 3x met «Unexpected end of JSON input»:
 *   het JSON-antwoord werd afgekapt op max_tokens 8000. Nu max_tokens 16000 (env FACTUUR_MAX_TOKENS); stopt het model toch op
 *   max_tokens, dan verdubbelt de volgende poging (tot 32000) en de fout zegt dat expliciet. Tekstblok gezocht op type 'text'.
 *   Timeout 120 s → 240 s (env FACTUUR_TIMEOUT_MS).
 * Versie: 1.6.2 (2026-12-09) — MODEL-TERUGVAL (Johan): claude-sonnet-4-5 is op 30-11-2026 uitgefaseerd (HTTP 404). Standaard nu
 *   claude-sonnet-5-5; geeft de API 404 «model … not found», dan kiest run() via /v1/models een model dat de API nu kent
 *   (sonnet, anders haiku) en probeert opnieuw — een volgende uitfasering legt de factuurintake niet meer stil.
 * Versie: 1.6.1 (2026-11-18) — JAARVERBRUIK (Johan): nieuw optioneel veld jaarverbruikKwh = het jaarverbruik dat de factuur
 *   EXPLICIET vermeldt (bv. Electrabel «Jaarverbruik : 1.043,010 MWh»). Additief; afnameKwh ongewijzigd. Gebruikt door Betere Lader.
 * Versie: 1.5.5 (2026-09-30) — PERIODE-RECONCILIATIE via tot_excl (Johan): sommige facturen leveren de ENERGIE-post én de
 *   afname als JAARcijfer terwijl distributie/heffingen/tot_excl de VERBRUIKSPERIODE (maand) betreffen (gemengde-periode-
 *   extractie; bv. Gerresheimer Momignies). tot_excl = periodetotaal = energie+distr+heffingen → energie_periode =
 *   tot_excl−distr−heffingen. Wijkt de gelezen energie daar >1,5× van af, dan herschalen we energie naar dat periode-bedrag
 *   en de afname met dezelfde factor (tenzij de overread-guard de afname al plausibel maakte). Alle posten op één periode-
 *   basis → ek.html annualiseert (×jf) uniform correct. Additief: mono-periode-facturen ongewijzigd.
 * Versie: 1.5.4 (2026-09-28) — AFNAME-OVERREAD-GUARD v2 (Johan): sterker anker. De LLM sommeerde de verbruiksHISTORIEK
 *   (12-13 mnd) als "periode-afname"; ek.html annualiseert dat (×365/periodedagen) → absurde MWh (bv. 2012 MWh op 38 kW,
 *   1-maandfactuur). Fix: correctie in prioriteit (1) piek+dal van DEZE periode (staan expliciet op de factuur, los van de
 *   historiek), (2) rekenkundige regelsom; is er GEEN plausibel anker, begrens dan op de fysieke max (piek×24×dagen) i.p.v.
 *   de onmogelijke waarde te bewaren + vlag _uncertain. Zo belandt er nooit een geannualiseerde absurde afname in het rapport.
 * Versie: 1.5.3 (2026-09-28) — AFNAME-OVERREAD-GUARD (Johan): de LLM telde soms de verbruiksHISTORIEK-grafiek mee bij
 *   afnameKwh/kost → fysiek onmogelijke afname (bv. 1368 MWh op 60 kW = loadfactor 260%). Fix: (1) prompt-hardening
 *   (gebruik NOOIT de historiek; afnameKwh = enkel de energie-verbruiksregels van deze periode) + (2) deterministische
 *   na-check: is afname > piek_kW×24×dagen (100% LF), corrigeer naar de som van de energie-verbruiksregels (piek+dal) en
 *   de kost-groepstotalen naar de geverifieerde regelsommen; geen regelsom → vlag afname_loadfactor_onmogelijk + _uncertain.
 *   Dormant bij normale facturen (ruim onder de cap). _lijnSommen helper. Flags: afname_overread_gecorrigeerd / _loadfactor_onmogelijk.
 * Versie: 1.5.2 (2026-09-26) — CONSOLIDATIE factuurpiek: baseCase.toegangsvermogenKw = gekozenMaxKw (max van
 *   toegangsvermogen/maandpiek/capaciteit) wanneer top-level leeg is → één bron van waarheid voor alle afnemers.
 *   Additief (overschrijft nooit een ingelezen toegangsvermogen). v1.4.7 (augustus 2026)
 *
 * Wijziging v1.4.6 → v1.4.7 (VOORSCHOTFACTUUR-GATE):
 *   Nieuwe velden is_voorschot (+ voorschot_reden) op de baseCase. Een voorschot-/
 *   tussentijdse factuur parst wél EAN/adres/DNB/leverancier maar géén verbruik/
 *   netkosten/maandpiek; zonder gate annualiseert de schil het voorschotbedrag stil fout.
 *   Detectie op twee niveaus: (a) prompt/schema-vlag door het model, (b) DETERMINISTISCHE
 *   na-check op de gestructureerde output (geen verbruiksregels; periode ≤ 35 d zonder
 *   netkosten-detail; geen maandpiek). ANTI-REGRESSIE: verbruik ÉN netkosten aanwezig →
 *   is_voorschot geforceerd op false (echte afrekening = ongewijzigd pad). De bestaande
 *   v1.3 voorschot-reconciliatie op AFREKENINGEN (bruto-totaal) blijft onaangeroerd.
 *
 * Wijziging v1.4.5 → v1.4.6 (PER-DAG-VERMOGEN — YUSO/Luminus-presentatiestijl):
 *   Sommige leveranciers presenteren de kW-posten (toegangsvermogen / maandpiek /
 *   overschrijding) als "kW × aantal dagen", met eenheidsprijs = maandtarief / dagen.
 *   Dan klopt aantal × eenheidsprijs = bedrag (regelcontrole vlagt niets), maar de
 *   afgelezen kW is ~dagen× te hoog (bv. 7.500 "kW" op 30 dagen = 250 kW echte piek).
 *   FIX: corrigeerPerDagVermogen() detecteert dit met Methode A (tariefkaart):
 *   impliciete kW = bedrag / (maandpiek_eur_kw_jaar × dagen/365). Is de getoonde kW
 *   ~dagen× groter dan die impliciete kW → per-dag → deel door dagen. De correctie
 *   (÷ dagen) is tarief-ONAFHANKELIJK; het maandtarief is enkel schaal-referentie, dus
 *   een LS/MS-mismatch (±factor 2) verstoort de detectie niet. Fallback zonder tarief:
 *   load factor (< 2% én na ÷dagen plausibel). Toegepast op _aansluitvermogenBron
 *   (toegang/maandpiek/capaciteit), aansluitVermogenKva én de rauwe _factuurRegels-aantallen,
 *   VÓÓR de aansluitvermogen-consolidatie. Vlag: _provider_flags 'per_dag_vermogen:<posten>',
 *   detail in parsed._perDagVermogen. Enkel €/kW-posten (LS); €/kWh blijft ongemoeid.
 * Wijziging v1.4.1 → v1.4.3 (BUG: capaciteit-dubbeltelling — foute onderhandelingsmarge):
 *   ROOT CAUSE: prompt en frontend hanteerden TEGENSTRIJDIGE contracten. De prompt zei
 *   "distributie = nettarieven EXCL capaciteit" (→ totaal = e+d+c+h), terwijl de
 *   frontend de capaciteit ván de distributie aftrekt (→ capaciteit ⊆ distributie,
 *   totaal = e+d+h). Het model volgde de frontend-logica (distributie = volledig
 *   groepstotaal B), waarna de voorschot-correctie herstelde naar sum_componenten
 *   (= e+d+h+c) en de capaciteit dus DUBBEL telde. Op een Elindus-afrekening (model las
 *   het netto saldo € 941,64 i.p.v. de bruto kost) gaf dat € 3.599,94 i.p.v. het echte
 *   € 3.354,69 → onderhandelingsmarge € 246 te groot (€ 786 i.p.v. € 540).
 *   FIX: één eenduidig contract — DRIE optelbare groepen (energie + distributie +
 *   heffingen); capaciteit is expliciet een SUBSET van distributie en wordt NOOIT
 *   opgeteld. Prompt herschreven, met zelfcontrole vóór antwoord. consistentieCheck
 *   rekent op sum_bruto (e+d+h) en geeft sum_bruto / delta_bruto_eur / delta_pct_bruto /
 *   capaciteit_subset_ok terug. Nieuwe statussen: CAPACITEIT_APART (leverancier zet
 *   capaciteit tóch náást distributie → som gecorrigeerd) en AFWIJKING wanneer
 *   capaciteit > distributie (fysiek onmogelijk → scan afgekeurd).
 *   De voorschot-correctie gebruikt nu altijd sum_bruto.
 *
 * Wijziging v1.4 → v1.4.1: Anthropic-call timeout 30s → 120s (HTTP 504 bij
 *   trage/meerpagina-PDF's opgelost).
 *
 * Wijzigingen v1.3 → v1.4 (sessie 9b — parser-uitbreiding voor CRM/deal-flow):
 *   1. Klantidentiteit: klantnummerLeverancier, contactpersoon, contractEinddatum.
 *   2. Multi-EAN: eanBlokken[] met {ean, rol (afname_elek/injectie_elek/gas),
 *      leveringsadres}; fallback vanuit eanNrs. eanNrs blijft gevuld (compat).
 *   3. Tariefkaart: _tariefkaart met eenheidstarieven (best-effort, null indien
 *      niet vermeld). Aanvullend; de sim gebruikt deze niet.
 *   4. _crmVelden: factuur-afleidbare Odoo res.partner x_-velden (Groep A +
 *      factuurdeel Groep B) klaar voor sessie 15. Groep C/D blijven null.
 *   5. max_tokens 4000 → 8000 (meer velden). Additief/niet-brekend: bestaande
 *      single-EAN baseCase-velden blijven leidend voor de simulatie.
 *
 * Wijzigingen v1.2 → v1.3 (bug: netto te betalen i.p.v. totale kost):
 *   1. Prompt: totaalExclBtw/totaalInclBtw = TOTALE kost van de periode (bruto,
 *      vóór aftrek voorschotten). Expliciet NIET het netto te betalen saldo.
 *   2. Prompt + schema: nieuwe velden voorschottenInclBtw en
 *      totaalTeBetalenInclBtw (informatief) voor afrekeningen/slotfacturen.
 *   3. Server-side reconciliatie: bij AFWIJKING + voorschot-indicatie wordt
 *      totaalExclBtw gecorrigeerd naar de som van de kost-componenten (bruto),
 *      totaalInclBtw herberekend, sumcheck bijgewerkt, _voorschot_correctie
 *      + flag 'totaal_gecorrigeerd_voor_voorschotten' toegevoegd.
 *
 * Wijzigingen v1.0 → v1.1 (na test-batch Eneco/Elindus/Luminus):
 *   1. Prompt: leverancier = commerciële merk (Eneco niet "Eneco Belgium",
 *      Luminus niet "EDF Luminus", Elindus niet "Elindus NV").
 *   2. Prompt: pvKwpAanwezig is STRIKT number|null. Geen string-flags.
 *   3. Schema: nieuw veld factuurType: "afname"|"injectie"|"gemengd"|"regularisatie"
 *   4. Prompt: klantnaam dedup ("NV NV"), adres-cleanup (interne codes verwijderen)
 *   5. Server-side sumCheck: Energie+Distributie+Heffingen+Capaciteit ≈ totaalExclBtw
 *   6. Server-side leeftijdscheck: factuurDatum > 18 maanden oud → flag.
 *   7. Detector volledig herontworpen — beslisboom met indicatoren:
 *        a. Expliciet niveau in factuur (MS/MV/HS/hoogspanning of LS/laagspanning)
 *        b. toegangsvermogen ≥ 100 kW → MS
 *        c. toegangsvermogen ≤ 56 kW + proportioneel afnametarief → LS
 *        d. LS reverse-engineering binnen 5% (recente factuur only)
 *   8. _uncertain opschoning: server haalt velden uit _uncertain die het zelf
 *      met confidence ≥ medium heeft kunnen invullen.
 */

// ─── DNB naam-mapping ─────────────────────────────────────────────────────────
const DNB_TO_TARIEF_KEY = {
  'Fluvius West': 'West',
  'Fluvius Antwerpen': 'Antwerpen',
  'Fluvius Halle-Vilvoorde': 'Halle-Vilv.',
  'Fluvius Imewo': 'Imewo',
  'Fluvius Kempen': 'Kempen',
  'Fluvius Limburg': 'Limburg',
  'Fluvius Midden-Vlaanderen': 'Midden-Vl.',
  'Fluvius Zenne-Dijle': 'Zenne-Dijle',
  'AIEG': 'AIEG',
  'ORES': 'ORES',
  'RESA': 'RESA',
  'REW': 'REW',
  'Sibelga': 'Sibelga',
  'AIESH': null,
};

// ─── Prompt builder ───────────────────────────────────────────────────────────
function buildSystemPrompt() {
  return `Je bent een expert in het lezen van Belgische elektriciteitsfacturen.

TAAK: Extraheer alle relevante velden en geef ze terug als VALIDE JSON volgens
het onderstaande schema. Geef GEEN extra tekst, GEEN markdown code-fences,
ALLEEN het JSON object.

ALGEMENE REGELS:
- Datumformaat: ALTIJD YYYY-MM-DD. Belgische facturen tonen meestal DD/MM/YYYY
  of DD-MM-YYYY — converteer correct.
- Eenheden: alle bedragen in EUR (excl BTW tenzij expliciet anders gevraagd),
  alle verbruiken in kWh (NIET MWh). Als de factuur MWh gebruikt: vermenigvuldig
  met 1000 voor kWh.
- Voor velden waar je NIET ZEKER bent: laat ze leeg (null) en voeg de veldnaam
  toe aan de "_uncertain" array. Maak NOOIT velden op.
- Indien meerdere EAN-nummers op de factuur staan: lijst ze allemaal in eanNrs.

LEVERANCIER (BIJZONDER):
Vul "leverancier" in met de COMMERCIELE MERKNAAM, niet de juridische entiteit.
  - "Eneco Belgium nv" → "Eneco"
  - "EDF Luminus nv" → "Luminus"
  - "Elindus NV" → "Elindus"
  - "Engie Electrabel" → "Engie"
  - "TotalEnergies Power & Gas Belgium" → "TotalEnergies"

KLANTNAAM CLEANUP:
- Verwijder dubbele rechtsvormen: "Vema Beton BV BV" → "Vema Beton BV"
- Verwijder "Tav. ..." prefixen wanneer ze de boekhouding/contactpersoon zijn
- Behoud rechtsvorm wel één keer: "Slagerij Janssens BV" blijft.

ADRES CLEANUP:
- Verwijder interne leverancier-codes tussen haakjes: "Land van Waaslaan(KAL) 3"
  → "Land van Waaslaan 3"
- Behoud postcode en gemeente.
- Indien klantadres en leveringsadres verschillen: vul beide in.

FACTUURTYPE:
Bepaal of de factuur een "afname", "injectie", "gemengd" of "regularisatie" is.
  - afname: klant heeft elektriciteit verbruikt, factuur toont kosten
  - injectie: factuur is een terugleververgoeding (PV-overschot, leverancier
    betaalt of compenseert klant)
  - gemengd: zowel afname als significante injectie (>5% van afname)
  - regularisatie: een correctie/herziening van een eerdere factuur ("Slot-
    factuur", "Rectificatie", "Regularisatie")

PERIODE EXTRACTIE:
Een Belgische elektriciteitsfactuur bevat meerdere soorten datums:
  - VERBRUIKSPERIODE (1 of meerdere) — DEZE GEBRUIKEN
  - Contractperiode/contractduur — NIET gebruiken voor periodeVan/Tot
  - Factuurdatum, betalingsdatum, vervaldatum — NIET gebruiken
Identificeer ALLE verbruiksperiodes. Indien meerdere aaneensluitende
deelperiodes (bv. tariefdetails per maand): neem het OMHULLENDE INTERVAL —
kleinste van-datum en grootste tot-datum.

AANSLUITVERMOGEN (BIJZONDER BELANGRIJK):
Zoek op de factuur ALLE voorkomens van vermogen-velden:
  a) "Toegangsvermogen" of "toegangsvermogen" (in kW — contractueel maximum)
  b) "Maandpiek" of "gemiddelde maandpiek" (in kW — gemeten piek deze maand)
  c) "(piek)capaciteit" of "capaciteitstarief basis" (in kW)
Vul deze in onder _aansluitvermogenBron als KW-waarden. Server berekent kVA.
Op MS/HS-facturen kan toegangsvermogen 1000+ kW zijn — dit is normaal.

SPANNINGSNIVEAU:
Zoek expliciete vermelding op factuur:
  - "MS", "MV", "HS", "Hoogspanning", "moyenne tension", tariefcodes met "HS"
    → spanningsniveau = "MS"
  - "LS", "Laagspanning", "BT", "basse tension"
    → spanningsniveau = "LS"
Als geen expliciete vermelding: laat null en flag in _uncertain. Server doet
post-extractie inferentie via beslisboom.

CAPACITEITSTARIEF EXTRACTIE:
Zoek naar regels met "Capaciteitstarief" / "Capaciteitsterm" als kostenpost.
Voor ELKE periode-regel:
  { van: "YYYY-MM-DD", tot: "YYYY-MM-DD", bedragExclBtw: <getal> }
Plaats deze als array in _capaciteitstariefRegels.

AFNAME / VERBRUIK — ENKEL DE FACTUURPERIODE (ZEER BELANGRIJK):
- afnameKwh = de totale afname (kWh) van de VERBRUIKSPERIODE van DEZE factuur — dat is
  de som van de energie-verbruiksregels in de kostentabel (bv. "Elektriciteit piekuren"
  + "Elektriciteit daluren", of één "Elektriciteit"-regel).
- GEBRUIK NOOIT de "Verbruikshistoriek" / "Uw historisch verbruik" / de grafiek met
  meerdere maanden/balken om afnameKwh of de kost te bepalen. Die toont vorige periodes
  en mag NIET opgeteld of overgenomen worden. Enkel de kostentabel van deze factuur telt.
- Controle: afnameKwh moet ≈ (piekuren kWh + daluren kWh) van deze periode zijn, en mag
  NOOIT groter zijn dan maandpiek_kW × 24 × aantal_dagen (dat zou loadfactor > 100% = onmogelijk).
  Klopt dat niet, dan heb je de historiek meegeteld — herlees en neem enkel de periode.

JAARVERBRUIK (apart veld, v1.6.1):
- jaarverbruikKwh = enkel als de factuur EXPLICIET een jaarverbruik / verbruik over 12 maanden als getal vermeldt
  (bv. "Jaarverbruik : 1.043,010 MWh", "Verbruik laatste 12 maanden", "Uw jaarverbruik"). Omzetten naar kWh.
- NIET optellen uit de verbruikshistoriek of een grafiek, NIET afleiden uit afnameKwh. Niet vermeld → null.
- Dit veld verandert afnameKwh NOOIT (afnameKwh blijft het volume van deze factuurperiode).

DAG/NACHT VERBRUIK:
- Als factuur expliciete kWh-totalen toont voor dag/nacht: vul direct in.
- Als alleen METERSTANDEN gegeven: bereken delta's. Vermeld in _provider_notes.
- Als enkelvoudige meter: laat afnameDagKwh/afnameNachtKwh null en flag in _uncertain.

INJECTIE EN PV:
- Als injectie-meterstanden onveranderd: injectieKwh = 0, pvKwpAanwezig = null
  (NIET 0 — onbekend, niet "geen PV").
- Als injectie ≠ 0 maar geen kWp gevonden: pvKwpAanwezig = null, voeg
  "injectie_zonder_kwp" toe aan _provider_flags.

pvKwpAanwezig is STRIKT een GETAL (kWp piekvermogen) of null. NOOIT een string.

FACTUURREGELS — DE BASIS VAN ALLES (v1.4.4, ZEER BELANGRIJK):
Neem in "_factuurRegels" ELKE detailregel over uit de kostentabel van de factuur —
dus élke lijn met een bedrag, van de eerste energie-regel tot de laatste heffing.
Sla GEEN enkele regel over, ook niet de kleine (dataservice, vaste vergoeding, …).
Per regel:
  - omschrijving   = de tekst zoals ze op de factuur staat
  - aantal         = het getal in de kolom "Aantal" (bv. 9536 bij "9.536 kWh",
                     30 bij "30 dagen", 98 bij "98,00 kVA x 30 dagen")
  - eenheid        = "kWh" | "dagen" | "kVA" | "kW" | null
  - eenheidsprijs  = het GETAL in de kolom "Eenheidsprijs" (bv. 0.11622 of 35.18)
  - prijs_eenheid  = de EENHEID die daar áchter staat, LETTERLIJK. Dit is cruciaal:
                     "EUR/kWh" | "EUR/kVA/jaar" | "EUR/kW/jaar" | "EUR/jaar" | ...
                     Bij "35,18 €/kVA/jaar" → prijs_eenheid = "EUR/kVA/jaar".
                     Bij "0,11622 €/kWh"    → prijs_eenheid = "EUR/kWh".
  - periode_dagen  = het AANTAL DAGEN dat de regel dekt, als dat vermeld staat.
                     Bij "98,00 kVA x 30 dagen" → aantal = 98, eenheid = "kVA",
                     periode_dagen = 30. Bij "30 dagen" als aantal → periode_dagen = 30.
                     Staat er geen dagental → null.
  - bedrag_excl    = het bedrag in de kolom "excl. BTW" (bv. 1108.31)
  - groep          = "energie" (leverancierskosten), "distributie" (nettarieven
                     netbeheerder) of "heffing" (accijnzen/overheidstoeslagen)
  - is_capaciteit  = true voor toegangsvermogen / maandpiek / overschrijding /
                     capaciteitstarief; anders false. (Deze regels zitten in de
                     groep "distributie".)
Staat er geen aantal of eenheidsprijs bij een regel: zet die op null, maar vul
bedrag_excl ALTIJD in.

CONTROLEER JEZELF VÓÓR JE ANTWOORDT (dit is verplicht):
  1. Per regel met aantal én eenheidsprijs moet de rekensom kloppen. LET OP: dat
     hangt af van prijs_eenheid — veel netkosten staan als JAARTARIEF en worden
     pro rata over de factuurperiode gerekend:
       - prijs per kWh   → bedrag = aantal × eenheidsprijs
         bv. 9.536 kWh × 0,11622 €/kWh = € 1.108,31
       - prijs per JAAR met een aantal in kVA/kW én periode_dagen
                         → bedrag = aantal × eenheidsprijs × periode_dagen / 365
         bv. 98 kVA × 35,18 €/kVA/jaar × 30/365 = € 283,36
       - prijs per JAAR met het aantal in DAGEN
                         → bedrag = eenheidsprijs × aantal / 365
         bv. 30 dagen × 35,00 €/jaar = € 2,88
     Klopt de som niet, dan heb je die regel verkeerd gelezen — herlees ze.
  2. De som van alle bedrag_excl ≈ het factuurtotaal excl. BTW dat onderaan de
     kostentabel staat. Wijkt dat af, dan mis je regels of las je er één fout.
  3. De groepstotalen hieronder MOETEN gelijk zijn aan de som van de regels per
     groep: totaalEnergieExclBtw = som van de "energie"-regels, enzovoort.
Los een afwijking op door te herlezen — NOOIT door een getal te schatten of aan
te passen zodat het toevallig klopt.

TOTAALBEDRAGEN — DRIE GROEPEN DIE ELKAAR NIET OVERLAPPEN (v1.4.3):
Er zijn PRECIES DRIE optelbare groepen: energie + distributie + heffingen.
Samen zijn ze de totale kost. Tel NOOIT een vierde groep erbij op.
- totaalEnergieExclBtw = ALLEEN kosten van de energieleverancier (commodity,
  markup, groene stroom/WKK-certificaten, vergroening, garantie van oorsprong,
  vaste vergoeding leverancier). NIET nettarieven, NIET heffingen.
- totaalDistributieExclBtw = ALLE nettarieven van de netbeheerder samen,
  INCLUSIEF het capaciteitstarief. Dus: databeheer/dataservice + proportioneel +
  transport + toegangsvermogen + maandpiek + overschrijding + overige nettarieven.
  Neem hier het VOLLEDIGE groepstotaal van de nettarieven-sectie.
- totaalCapaciteitExclBtw = het DEEL van totaalDistributieExclBtw dat capaciteit
  is (toegangsvermogen + maandpiek + overschrijding + capaciteitstarief).
  LET OP: dit is een SUBSET van totaalDistributieExclBtw, GEEN aparte groep.
  Het mag dus NOOIT bij de som worden opgeteld. Er geldt altijd:
  totaalCapaciteitExclBtw <= totaalDistributieExclBtw.
- totaalHeffingenExclBtw = bijdragen, accijnzen, energiefonds, federale/Vlaamse
  heffingen (de "toeslagen/overheden"-sectie).
- totaalExclBtw = de TOTALE KOST (excl BTW) van de verbruiksperiode, VÓÓR aftrek
  van reeds betaalde voorschotten. Dit is NIET het "netto te betalen" saldo.
  Er MOET gelden: totaalExclBtw ≈ energie + distributie + heffingen.
  Controleer dit zelf vóór je antwoordt: tel de drie groepen op en vergelijk met
  het factuurtotaal dat je las. Wijken ze af, herlees dan de factuur en corrigeer,
  in plaats van een schatting te geven.
- totaalInclBtw = diezelfde TOTALE KOST maar inclusief BTW (eveneens vóór aftrek
  van voorschotten).

AFREKENING / SLOTFACTUUR / REGULARISATIE — VOORSCHOTTEN (ZEER BELANGRIJK):
Veel facturen zijn een AFREKENING: ze tonen eerst de volledige "Totale kost" /
"Totaal energiekost" / "Totaal van deze afrekening" voor de periode, en trekken
daarna reeds gefactureerde VOORSCHOTTEN af. Wat overblijft is een klein bedrag
"Saldo", "Te betalen", "Netto te betalen" of "Terug te krijgen".
  - Gebruik voor totaalExclBtw en totaalInclBtw ALTIJD de volledige TOTALE KOST
    (onderaan de afrekening) — NOOIT het netto te betalen saldo na voorschotten.
    Zoek expliciet naar de regel die het periodetotaal geeft vóór de aftrek van
    voorschotten; die som moet ± gelijk zijn aan energie+distributie+capaciteit+
    heffingen.
  - Zet het reeds betaalde/afgetrokken voorschot-bedrag (positief getal, incl BTW
    zoals vermeld) in "voorschottenInclBtw". Meerdere voorschotten: som ze op.
  - Zet het uiteindelijke netto te betalen (of terug te krijgen, dan negatief)
    saldo in "totaalTeBetalenInclBtw". Dit veld is puur informatief en wordt NIET
    als factuurtotaal gebruikt.
  - Gewone maandfactuur zonder voorschotten: voorschottenInclBtw = 0 en
    totaalTeBetalenInclBtw = totaalInclBtw.

VOORSCHOTFACTUUR — DETECTIE (v1.4.7, ZEER BELANGRIJK — verwar NIET met een afrekening):
Een VOORSCHOTFACTUUR (ook: "tussentijdse factuur", "acompte", "voorschot") is GEEN
afrekening: ze bevat GEEN gemeten verbruik en GEEN afgerekende netkosten. Ze vraagt
enkel een geraamd voorschotbedrag voor een korte periode (vaak één maand). Kenmerken:
  - "Voorschot", "Voorschotfactuur", "Tussentijdse factuur" of "Acompte" in de kop of
    als omschrijving van de enige/grootste regel.
  - GEEN verbruiksregels (geen kWh/MWh-hoeveelheden), GEEN meterstanden.
  - GEEN gedetailleerde netkosten (distributie/capaciteit/heffingen) — hooguit één
    globaal voorschotbedrag.
  - Korte periode (± een maand) en geen maandpiek/toegangsvermogen afgerekend.
Zet dan "is_voorschot": true en beschrijf kort in "voorschot_reden" waarom (bv.
"kop vermeldt Voorschotfactuur; geen verbruiksregels; periode 1 maand").
CRUCIAAL ONDERSCHEID: een AFREKENING/SLOTFACTUUR/REGULARISATIE die reeds betaalde
VOORSCHOTTEN AFTREKT is GEEN voorschotfactuur → "is_voorschot": false. Die heeft wél
gemeten verbruik én netkosten; het woord "voorschot" staat er enkel in de aftrek-
regels. Twijfel je, en zijn er verbruiksregels én netkosten? → is_voorschot = false.

KLANTIDENTITEIT (v1.4 — voor CRM):
- klantnummerLeverancier: het klant-/contractnummer dat de LEVERANCIER aan de
  klant toekent (staat vaak bovenaan bij de klantgegevens). NIET het EAN, NIET
  het factuurnummer.
- contactpersoon: naam van de contactpersoon/boekhouding indien vermeld
  ("T.a.v. ...", "Contact: ..."). Anders null.
- contractEinddatum: de einddatum van het LEVERINGSCONTRACT indien de factuur die
  vermeldt (bv. "contract loopt tot 31/12/2026"). Dit is NIET de verbruiksperiode
  en NIET de vervaldatum. Laat null als niet vermeld.

MEERDERE EAN'S (v1.4):
Een factuur kan meerdere EAN's bevatten (elektriciteit afname, elektriciteit
injectie, aardgas). Lijst ELKE gevonden EAN in "eanBlokken" met zijn rol en
leveringsadres. Blijf daarnaast eanNrs vullen (alle EAN-strings) voor compat.
  - rol = "afname_elek" | "injectie_elek" | "gas"
  - Bij twijfel over de rol: kies "afname_elek".
  - v1.6 VOLLEDIGHEID: overloop ELKE pagina van ELK document, ook bijlagen, detail- of
    overzichtstabellen per aansluiting/leveringspunt en collectieve facturen met meerdere
    sites. Een EAN is een code van 18 cijfers die begint met 54 (vaak "5414…"), soms met
    spaties gegroepeerd — schrijf hem zonder spaties. Mis er GEEN enkele: elke afname-,
    injectie- en gas-EAN moet in eanBlokken én eanNrs staan, elk één keer.

TARIEFKAART (v1.4, best-effort):
Vul "_tariefkaart" met de EENHEIDSTARIEVEN die letterlijk op de factuur staan
(niet de totaalbedragen — die zitten al in de totaal*-velden). Eenheden exact
volgen: €/MWh, €/kW/jaar, €/jaar. Laat elk veld null als het niet expliciet op
de factuur staat — verzin NOOIT een tarief. Voeg onzekere velden toe aan
_uncertain. Deze tariefkaart is aanvullend (voor CRM/vergelijking); de sim
gebruikt ze niet.

JSON SCHEMA (output):
{
  "factuurNummer": string,
  "factuurDatum": "YYYY-MM-DD",
  "factuurType": "afname" | "injectie" | "gemengd" | "regularisatie",
  "klantNaam": string,
  "klantBtw": string of null,
  "klantAdres": string,
  "leveringsadres": string,
  "eanNrs": [string],
  "aansluitVermogenKva": number of null,
  "spanningsniveau": "LS" | "MS" | null,
  "dnb": string of null,
  "periodeVan": "YYYY-MM-DD",
  "periodeTot": "YYYY-MM-DD",
  "afnameKwh": number,
  "jaarverbruikKwh": number of null,
  "afnameDagKwh": number of null,
  "afnameNachtKwh": number of null,
  "injectieKwh": number,
  "pvKwpAanwezig": number of null,
  "totaalEnergieExclBtw": number,
  "totaalDistributieExclBtw": number,
  "totaalHeffingenExclBtw": number,
  "totaalCapaciteitExclBtw": number,
  "totaalExclBtw": number,
  "totaalInclBtw": number,
  "totaalTeBetalenInclBtw": number of null,
  "voorschottenInclBtw": number of null,
  "is_voorschot": boolean,
  "voorschot_reden": string of null,
  "_factuurRegels": [
    {
      "omschrijving": string,
      "aantal": number of null,
      "eenheid": string of null,
      "eenheidsprijs": number of null,
      "prijs_eenheid": string of null,
      "periode_dagen": number of null,
      "bedrag_excl": number,
      "groep": "energie" | "distributie" | "heffing",
      "is_capaciteit": boolean
    }
  ],
  "leverancier": string,
  "leverancierTariefformule": string,
  "klantnummerLeverancier": string of null,
  "contactpersoon": string of null,
  "contractEinddatum": "YYYY-MM-DD" of null,
  "eanBlokken": [
    { "ean": string, "rol": "afname_elek" | "injectie_elek" | "gas", "leveringsadres": string of null }
  ],
  "_tariefkaart": {
    "energie_dag_eur_mwh": number of null,
    "energie_nacht_eur_mwh": number of null,
    "energie_enkelvoudig_eur_mwh": number of null,
    "vaste_vergoeding_eur_jaar": number of null,
    "capaciteitstarief_eur_kw_jaar": number of null,
    "toegangsvermogen_kw": number of null,
    "distributie_proportioneel_eur_mwh": number of null,
    "transport_eur_mwh": number of null,
    "databeheer_eur_jaar": number of null,
    "accijnzen_eur_mwh": number of null,
    "heffingen_eur_mwh": number of null,
    "gsc_eur_mwh": number of null,
    "wkk_eur_mwh": number of null
  },
  "_aansluitvermogenBron": {
    "toegangsvermogenKw": number of null,
    "maandpiekKw": number of null,
    "capaciteitKw": number of null
  },
  "_capaciteitstariefRegels": [
    { "van": "YYYY-MM-DD", "tot": "YYYY-MM-DD", "bedragExclBtw": number }
  ],
  "_provider_flags": [string],
  "_uncertain": [string],
  "_provider_notes": string
}

Geef ALLEEN het JSON object terug, zonder enige andere tekst eromheen.`;
}

// ─── Anthropic API call ──────────────────────────────────────────────────────
// 1.6.2: model dat de API nu kent (cache 24 u) — terugval als het ingestelde model uitgefaseerd is.
const _modelCache = { id: null, ts: 0 };
function _isModelWeg(e) { const t = String((e && e.message) || ''); return /HTTP 404/.test(t) && /not_found_error/.test(t) && /model/i.test(t); }
async function kiesActueelModel(apiKey, nietDit) {
  if (_modelCache.id && _modelCache.id !== nietDit && Date.now() - _modelCache.ts < 86400e3) return _modelCache.id;
  try {
    const r = await fetch('https://api.anthropic.com/v1/models?limit=100', { headers: { 'x-api-key': apiKey, 'anthropic-version': '2023-06-01' } });
    const j = await r.json(); const ids = ((j && j.data) || []).map(m => m.id).filter(id => id && id !== nietDit);
    const kies = ids.find(id => /sonnet/i.test(id)) || ids.find(id => /haiku/i.test(id)) || ids[0] || null;
    if (kies) { _modelCache.id = kies; _modelCache.ts = Date.now(); }
    return kies;
  } catch (e) { return null; }
}

async function callAnthropic({ apiKey, model, files, timeoutMs = (+process.env.FACTUUR_TIMEOUT_MS || 240000), maxTokens = (+process.env.FACTUUR_MAX_TOKENS || 16000) }) {
  // v1.4.1: timeout 30s → 120s. Sonnet-4-5 die een PDF van meerdere pagina's leest
  // (max_tokens 8000, multi-EAN + tariefkaart + CRM) haalde regelmatig >30s → HTTP 504.
  // Railway kapt de request niet af binnen 120s, dus dit is de veilige bovengrens.
  const contentBlocks = files.map(f => {
    if (f.mediaType === 'application/pdf') {
      return { type: 'document', source: { type: 'base64', media_type: 'application/pdf', data: f.base64 } };
    } else if (['image/jpeg', 'image/png', 'image/gif', 'image/webp'].includes(f.mediaType)) {
      return { type: 'image', source: { type: 'base64', media_type: f.mediaType, data: f.base64 } };
    }
    throw new Error(`Niet-ondersteund bestandstype: ${f.mediaType}`);
  });
  contentBlocks.push({
    type: 'text',
    text: 'Extraheer alle velden uit deze factuur volgens het schema. Geef alleen het JSON object terug.'
  });

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);

  try {
    const r = await fetch('https://api.anthropic.com/v1/messages', {
      method: 'POST',
      headers: {
        'x-api-key': apiKey,
        'anthropic-version': '2023-06-01',
        'content-type': 'application/json'
      },
      body: JSON.stringify({
        model,
        max_tokens: maxTokens,   // v1.6.3: 8000 → 16000 (afgekapte JSON bij grote facturen)
        system: buildSystemPrompt(),
        messages: [{ role: 'user', content: contentBlocks }]
      }),
      signal: controller.signal
    });

    if (!r.ok) {
      const errBody = await r.text().catch(() => '');
      throw new Error(`Anthropic HTTP ${r.status}: ${errBody.slice(0, 300)}`);
    }
    const json = await r.json();
    const tb = (json.content || []).filter(b => b && b.type === 'text').map(b => b.text || '').join('');   // v1.6.3
    if (json.stop_reason === 'max_tokens') { const e = new Error(`antwoord afgekapt op max_tokens ${maxTokens}`); e.maxTokens = maxTokens; throw e; }
    return { rawText: tb, usage: json.usage || {} };
  } finally {
    clearTimeout(timer);
  }
}

// ─── JSON parser ─────────────────────────────────────────────────────────────
function parseJsonResponse(rawText) {
  let cleaned = rawText.trim();
  cleaned = cleaned.replace(/^```(?:json)?\s*/i, '').replace(/\s*```$/i, '');
  const firstBrace = cleaned.indexOf('{');
  const lastBrace = cleaned.lastIndexOf('}');
  if (firstBrace > 0 && lastBrace > firstBrace) {
    cleaned = cleaned.slice(firstBrace, lastBrace + 1);
  }
  return JSON.parse(cleaned);
}

// ─── Postcode → DNB lookup ────────────────────────────────────────────────────
function extractPostcode(adres) {
  if (!adres || typeof adres !== 'string') return null;
  const m = adres.match(/\b([1-9]\d{3})\b/);
  return m ? m[1] : null;
}

function lookupDnb(adres, postcodes) {
  const pc = extractPostcode(adres);
  if (!pc) return { postcode: null, dnb: null, gemeenten: [] };
  const entry = postcodes[pc];
  if (!entry) return { postcode: pc, dnb: null, gemeenten: [] };
  return { postcode: pc, dnb: entry.dnb, gemeenten: entry.gemeenten || [] };
}

// ─── Factuur leeftijds- en periode-analyse ───────────────────────────────────
//
// BELANGRIJK CONTEXT:
// data/tarieven.json bevat ÉÉN tariefset per DNB|niveau (geen historiek).
// We nemen aan dat dat de huidige (referentie)tarieven zijn — typisch 2025-2026.
// Voor facturen waarvan de VERBRUIKSPERIODE volledig in een ander tariefjaar
// valt, kan de capaciteitstarief reverse-engineering systematisch afwijken
// (Vlaamse nettarieven stegen ~33% van 2024 → 2025 volgens Vlaamse Nutsregulator).
//
// Strategie tot historische tarieven beschikbaar zijn:
//   - leeftijdMaanden > 18 → factuur "oud" → RE niet vertrouwen (medium ipv high)
//   - factuur dekt jaar(en) ≠ TARIEVEN_REFERENTIEJAAR → flag in _provider_flags
//   - factuur overspant jaargrens → confidence-downgrade en flag
const TARIEVEN_REFERENTIEJAAR = 2027;  // Bump dit wanneer tarieven.json wordt vernieuwd (16-12-2026: Vlaanderen 2027; Wallonie/Brussel nog 2026)

function isFactuurOud(factuurDatum, maxMaanden = 18) {
  if (!factuurDatum) return { oud: false, leeftijdMaanden: null };
  const fd = new Date(factuurDatum);
  if (isNaN(fd)) return { oud: false, leeftijdMaanden: null };
  const nu = new Date();
  const verschilMs = nu.getTime() - fd.getTime();
  const leeftijdMaanden = verschilMs / (1000 * 60 * 60 * 24 * 30.44);
  return {
    oud: leeftijdMaanden > maxMaanden,
    leeftijdMaanden: Math.round(leeftijdMaanden * 10) / 10
  };
}

// Welke kalenderjaren raakt een verbruiksperiode, en met welk %?
function jarenOverspand(periodeVan, periodeTot) {
  if (!periodeVan || !periodeTot) return null;
  const v = new Date(periodeVan);
  const t = new Date(periodeTot);
  if (isNaN(v) || isNaN(t) || v > t) return null;
  const totaalDagen = Math.round((t.getTime() - v.getTime()) / 86400000) + 1;
  const jaren = {};
  let cur = new Date(v);
  while (cur <= t) {
    const jr = cur.getFullYear();
    const eindJaar = new Date(jr, 11, 31);
    const eind = eindJaar < t ? eindJaar : t;
    const dagenDitJaar = Math.round((eind.getTime() - cur.getTime()) / 86400000) + 1;
    jaren[jr] = (jaren[jr] || 0) + dagenDitJaar / totaalDagen;
    cur = new Date(eind.getTime() + 86400000);
  }
  // Rond percentages af op 1 decimaal
  const out = {};
  for (const [jr, pct] of Object.entries(jaren)) {
    out[jr] = Math.round(pct * 1000) / 10;  // % met 1 decimaal
  }
  return out;
}

// Tariefjaar-confidence: hoe goed matcht de factuurperiode met onze tariefset?
function evalTariefjaarMatch(periodeVan, periodeTot) {
  const jaren = jarenOverspand(periodeVan, periodeTot);
  if (!jaren) return { match: 'unknown', jaren: null, opmerking: 'Geen periode beschikbaar' };

  const jrSleutels = Object.keys(jaren).map(Number);
  const refJaar = TARIEVEN_REFERENTIEJAAR;

  // Volledig in referentiejaar?
  if (jrSleutels.length === 1 && jrSleutels[0] === refJaar) {
    return { match: 'exact', jaren, opmerking: `Periode volledig in ${refJaar} (referentiejaar tarieven.json).` };
  }
  // Volledig in aangrenzend jaar (referentiejaar ± 1)?
  if (jrSleutels.length === 1 && Math.abs(jrSleutels[0] - refJaar) <= 1) {
    return {
      match: 'aangrenzend_jaar',
      jaren,
      opmerking: `Periode in ${jrSleutels[0]} — referentiejaar tarieven.json is ${refJaar}. Tarieven kunnen lichtjes afwijken.`
    };
  }
  // Overspant jaargrens met meerderheid in referentiejaar of aangrenzend?
  if (jrSleutels.length === 2) {
    const dichtst = jrSleutels.reduce((a, b) =>
      Math.abs(a - refJaar) < Math.abs(b - refJaar) ? a : b);
    if (Math.abs(dichtst - refJaar) <= 1) {
      const pctRef = jaren[refJaar] || 0;
      return {
        match: 'overspant_jaargrens',
        jaren,
        opmerking: `Periode overspant jaargrens — ${pctRef}% in referentiejaar ${refJaar}, rest in aangrenzend jaar.`
      };
    }
  }
  // Volledig in een ander tariefjaar (>1 jaar verschil)
  return {
    match: 'ander_tariefjaar',
    jaren,
    opmerking: `Periode (${jrSleutels.join(', ')}) ligt buiten referentiejaar ${refJaar} ± 1 — capaciteitstarief reverse-engineering NIET betrouwbaar.`
  };
}

// ─── Spanningsniveau-detector — beslisboom v1.1 ───────────────────────────────
function dagenTussen(vanStr, totStr) {
  const van = new Date(vanStr);
  const tot = new Date(totStr);
  if (isNaN(van) || isNaN(tot)) return null;
  const ms = tot.getTime() - van.getTime();
  return Math.round(ms / 86400000) + 1;
}

// v1.5.2 (Johan): WERKELIJK GEFACTUREERDE DAGEN. 'tot' op de 1e van een maand = EXCLUSIEVE einddatum
//   (bv. 01-06 tot 01-07 = 30 dagen, niet 31) → belangrijk voor kW×dagen-capaciteitsposten.
function billedDays(vanStr, totStr) {
  const d = dagenTussen(vanStr, totStr); if (!d) return d;
  const t = String(totStr || ''); let dag = null;
  let m = t.match(/^(\d{4})-(\d{1,2})-(\d{1,2})/); if (m) dag = +m[3];
  else { m = t.match(/^(\d{1,2})[\/-](\d{1,2})[\/-](\d{4})/); if (m) dag = +m[1]; }
  return (dag === 1) ? Math.max(1, d - 1) : d;
}

// v1.5.6 (Johan): ROBUUSTE FACTUURPERIODE. De kW×dagen-capaciteitsposten (toegangsvermogen ÷ dagen) ÉN de
//   client-annualisatie in ek.html (afname ×365/periodedagen) hangen beide VOLLEDIG af van de factuurperiode.
//   Een gescande factuur laat de LLM de EINDdatum soms fout lezen (bv. 08-07 i.p.v. 01-07 → 37 i.p.v. 30 dagen)
//   → toegangsvermogen 12.750/37 = 345 i.p.v. /30 = 425, én afname ×(365/37) i.p.v. ×12 (≈662 i.p.v. ≈805 MWh).
//   Fix: een periode die duidelijk ~1 maand of ~1 jaar is maar met een AFWIJKEND dagaantal, snappen we naar de
//   exacte kalendermaand / het exacte jaar vanaf de (betrouwbaardere) STARTdatum, en corrigeren parsed.periodeTot
//   zodat ALLE afnemers (server-per-dag-correctie + client-annualisatie) dezelfde juiste dagen zien. Puur string-
//   rekenwerk (geen Date-TZ-valkuilen). Een plausibel maand- (28–31) of jaaraantal (362–366) blijft ONGEMOEID.
function normaliseerPeriode(parsed) {
  try {
    const vs = String((parsed && parsed.periodeVan) || '');
    let y, mo, da, m;
    if ((m = vs.match(/^(\d{4})-(\d{1,2})-(\d{1,2})/))) { y = +m[1]; mo = +m[2]; da = +m[3]; }
    else if ((m = vs.match(/^(\d{1,2})[\/-](\d{1,2})[\/-](\d{4})/))) { da = +m[1]; mo = +m[2]; y = +m[3]; }
    if (!y || !mo || !da) return null;
    const bill = billedDays(parsed.periodeVan, parsed.periodeTot) || dagenTussen(parsed.periodeVan, parsed.periodeTot);
    if (!(bill > 1)) return null;
    const p2 = n => (n < 10 ? '0' : '') + n;
    let doel = null, soort = null;
    if (bill >= 26 && bill <= 46 && !(bill >= 28 && bill <= 31)) {              // ~maand maar afwijkend → kalendermaand vanaf start
      let ny = y, nm = mo + 1; if (nm > 12) { nm = 1; ny++; }
      doel = ny + '-' + p2(nm) + '-' + p2(da); soort = 'maand';
    } else if (bill >= 330 && bill <= 400 && !(bill >= 362 && bill <= 366)) {   // ~jaar maar afwijkend → exact 1 jaar vanaf start
      doel = (y + 1) + '-' + p2(mo) + '-' + p2(da); soort = 'jaar';
    }
    if (!doel) return null;
    const nieuwBill = billedDays(parsed.periodeVan, doel);
    if (!(nieuwBill > 1) || doel === parsed.periodeTot) return null;
    const info = { van: parsed.periodeVan, tot_rauw: parsed.periodeTot, tot_norm: doel, dagen_rauw: bill, dagen_norm: nieuwBill, soort };
    parsed._periodeNorm = info;
    parsed.periodeTot = doel;
    return info;
  } catch (e) { return null; }
}

// v1.4.6: PER-DAG-VERMOGEN-CORRECTIE (YUSO/Luminus).
// Sommige leveranciers tonen de kW-posten (toegangsvermogen/maandpiek/overschrijding) als
// "kW × aantal dagen" met eenheidsprijs = maandtarief/dagen. Dan klopt aantal × eenheidsprijs = bedrag
// (dus regelsCheck vlagt niets), maar de afgelezen kW is ~dagen× te hoog (bv. 7.500 "kW" op 30 dagen
// = 250 kW). Detectie = Methode A (tariefkaart): impliciete kW = bedrag / (maandtarief_eur_kw_jaar ×
// dagen/365). Is de getoonde kW ~dagen× groter dan die impliciete kW → per-dag → deel door dagen.
// De correctie (÷ dagen) is tarief-ONAFHANKELIJK; het maandtarief dient enkel als schaal-referentie,
// dus een LS/MS-tariefmismatch (±factor 2) verstoort de detectie niet (de ×dagen-factor ~30 domineert).
// Fallback zonder tarief: load factor (< 2% én na ÷dagen plausibel).
function corrigeerPerDagVermogen(parsed, bron, dnbTariefKey, tarieven) {
  const dagen = dagenTussen(parsed.periodeVan, parsed.periodeTot);
  if (!(dagen > 1)) return null;
  const dagenBill = billedDays(parsed.periodeVan, parsed.periodeTot) || dagen;   // v1.5.2: werkelijk gefactureerde dagen (maand-exclusieve einddatum) i.p.v. dagen+1
  const tk = dnbTariefKey ? (tarieven[dnbTariefKey + '|LS'] || tarieven[dnbTariefKey + '|MS']) : null;
  const T = tk ? Number(tk.maandpiek_eur_kw_jaar) : null;   // €/kW/jaar — schaal-referentie
  const regels = Array.isArray(parsed._factuurRegels) ? parsed._factuurRegels : [];
  const afname = Number(parsed.afnameKwh) || 0;
  const info = { dagen, methode: null, gecorrigeerd: [] };

  function bedragVoor(keywords) {
    let som = 0, gevonden = false;
    for (const r of regels) {
      if (!r || r.is_capaciteit !== true) continue;
      const o = String(r.omschrijving || '').toLowerCase();
      const e = String(r.eenheid || '').toLowerCase();
      if ((e.indexOf('kw') === 0 || e.indexOf('kva') === 0) && keywords.some(k => o.indexOf(k) !== -1)) {
        const b = Number(r.bedrag_excl); if (isFinite(b) && b > 0) { som += b; gevonden = true; }
      }
    }
    return gevonden ? som : null;
  }
  function isPerDag(kw, bedrag) {
    if (!(kw > 0)) return false;
    if (T > 0 && bedrag > 0) {                              // Methode A — tariefkaart
      const impl = bedrag / (T * dagen / 365);
      if (impl > 0 && (kw / impl) > dagen * 0.5) { info.methode = info.methode || 'tariefkaart'; return true; }
      if (impl > 0 && (kw / impl) < 2.5) return false;     // duidelijk normaal → nooit corrigeren
    }
    if (afname > 0) {                                       // fallback — load factor
      const lf = afname / (kw * dagen * 24);
      if (lf < 0.02 && lf * dagen <= 1.0) { info.methode = info.methode || 'load_factor'; return true; }
    }
    return false;
  }
  function corr(kw, keywords, label) {
    if (!(typeof kw === 'number' && kw > 0)) return kw;
    if (isPerDag(kw, bedragVoor(keywords))) {
      const echt = Math.round(kw / dagenBill);
      info.gecorrigeerd.push({ post: label, rauw_kw: Math.round(kw), gecorrigeerd_kw: echt });
      return echt;
    }
    return kw;
  }

  if (bron) {
    if (typeof bron.toegangsvermogenKw === 'number') bron.toegangsvermogenKw = corr(bron.toegangsvermogenKw, ['toegang'], 'toegangsvermogen');
    if (typeof bron.maandpiekKw === 'number')        bron.maandpiekKw        = corr(bron.maandpiekKw, ['maandpiek', 'piek'], 'maandpiek');
    if (typeof bron.capaciteitKw === 'number')       bron.capaciteitKw       = corr(bron.capaciteitKw, ['capaciteit', 'vermogen'], 'capaciteit');
  }
  if (typeof parsed.aansluitVermogenKva === 'number')
    parsed.aansluitVermogenKva = corr(parsed.aansluitVermogenKva, ['toegang', 'aansluit', 'vermogen'], 'aansluitVermogenKva');

  // v1.5.2 (Johan): TARIEF-VERANKERD TOEGANGSVERMOGEN. Het €-bedrag van "Kosten toegangsvermogen"
  //   ÷ (Fluvius-tarief toegangsvermogen €/kW/jaar × dagen/365) = het echte kW, ON-afhankelijk van de
  //   afgelezen kW (vangt bv. een LLM-mislezing 250 i.p.v. 425). Enkel bij gekende LS/MS + tarief + plausibele LF.
  try {
    const _sp = (parsed.spanningsniveau === 'MS' || parsed.spanningsniveau === 'LS') ? parsed.spanningsniveau : null;
    const _tkT = (_sp && dnbTariefKey) ? tarieven[dnbTariefKey + '|' + _sp] : null;
    const _Tt = _tkT ? (Number(_tkT.toegangsvermogen_eur_kw_jaar) || 0) : 0;
    const _dB = billedDays(parsed.periodeVan, parsed.periodeTot) || dagen;
    let _bedragToeg = 0;
    for (const r of regels) {
      if (!r || r.is_capaciteit !== true) continue;
      const o = String(r.omschrijving || '').toLowerCase(), e = String(r.eenheid || '').toLowerCase();
      if (e.indexOf('kw') !== 0) continue;
      if (o.indexOf('overschrijd') !== -1) continue;
      if (o.indexOf('toegang') !== -1) { const b = Number(r.bedrag_excl); if (isFinite(b) && b > 0) _bedragToeg += b; }
    }
    if (_Tt > 0 && _bedragToeg > 0 && _dB > 1) {
      const _impl = Math.round(_bedragToeg / (_Tt * _dB / 365));
      const _lf = afname > 0 ? afname / (_impl * _dB * 24) : 0.1;
      if (_impl > 0 && _lf > 0.02 && _lf < 0.95) {
        const _rauw = (bron && Number(bron.toegangsvermogenKw)) || null;
        if (bron) bron.toegangsvermogenKw = _impl;
        parsed.toegangsvermogen_kw = _impl;
        parsed.aansluitVermogenKva = _impl;
        info.gecorrigeerd.push({ post: 'toegangsvermogen', methode: 'tariefkaart_bedrag', rauw_kw: _rauw, gecorrigeerd_kw: _impl });
        info.tariefVerankerdToegang = { bedrag_excl: Math.round(_bedragToeg), tarief_eur_kw_jaar: _Tt, dagen: _dB, kW: _impl, rauw_kW: _rauw, spanning: _sp };
      }
    }
  } catch (e) {}

  // v1.5.3 (Johan): kW ROBUUST uit bedrag ÷ eenheidsprijs (de factuur-eigen rekensom, LLM-ONAFHANKELIJK). Een gescande
  //   factuur laat de LLM soms het Belgische duizendpunt vallen ("12.750,00 kW" → 12,75); bedrag_excl/eenheidsprijs
  //   herstelt dan het echte kW(×dagen) → ÷ gefactureerde dagen = echt kW. Werkt OOK zonder gekende DNB-tariefkaart
  //   (i.t.t. de tarief-verankering hierboven). Overschrijft enkel bij >20% afwijking van de afgelezen kW.
  try {
    const _toegBedragKw = (keywords) => {
      let raw = 0, ok = false;
      for (const r of regels) {
        if (!r || r.is_capaciteit !== true) continue;
        const o = String(r.omschrijving || '').toLowerCase(), e = String(r.eenheid || '').toLowerCase();
        if (e.indexOf('kw') !== 0) continue;
        if (o.indexOf('overschrijd') !== -1) continue;
        if (!keywords.some(k => o.indexOf(k) !== -1)) continue;
        const b = Number(r.bedrag_excl), p = Number(r.eenheidsprijs);
        if (isFinite(b) && b > 0 && isFinite(p) && p > 0) { raw += b / p; ok = true; }
      }
      return ok ? raw : null;
    };
    const _raw = _toegBedragKw(['toegang']);
    if (_raw && _raw > 0 && !info.tariefVerankerdToegang) {   // tarief-verankering (indien die al corrigeerde) heeft voorrang
      const _echt = isPerDag(_raw, bedragVoor(['toegang'])) ? Math.round(_raw / dagenBill) : Math.round(_raw);
      const _huidig = (bron && Number(bron.toegangsvermogenKw)) || Number(parsed.toegangsvermogen_kw) || Number(parsed.aansluitVermogenKva) || 0;
      if (_echt > 0 && (_huidig <= 0 || Math.abs(_echt - _huidig) / _echt > 0.2)) {
        if (bron) bron.toegangsvermogenKw = _echt;
        parsed.toegangsvermogen_kw = _echt;
        // aansluitVermogenKva enkel overschrijven als ze ontbreekt of >50% afwijkt (behoud cosφ-waarde zoals 447 bij 425 kW).
        if (!(Number(parsed.aansluitVermogenKva) > 0) || Math.abs(Number(parsed.aansluitVermogenKva) - _echt) / _echt > 0.5)
          parsed.aansluitVermogenKva = _echt;
        info.gecorrigeerd.push({ post: 'toegangsvermogen', methode: 'bedrag_div_eenheidsprijs', rauw_kw: _huidig || null, gecorrigeerd_kw: _echt });
      }
    }
  } catch (e) {}

  // Ook de rauwe kW/kVA-capaciteitsregels normaliseren (consistentie + weergave).
  if (info.gecorrigeerd.length) {
    for (const r of regels) {
      if (!r || r.is_capaciteit !== true) continue;
      const e = String(r.eenheid || '').toLowerCase();
      const a = Number(r.aantal), b = Number(r.bedrag_excl);
      if ((e.indexOf('kw') === 0 || e.indexOf('kva') === 0) && a > 0 && isPerDag(a, isFinite(b) ? b : 0)) {
        r._aantal_rauw = a; r.aantal = Math.round(a / dagenBill); r._perdag = true;
      }
    }
  }
  return info.gecorrigeerd.length ? info : null;
}

// LS reverse engineering — geeft 'high' (<2%), 'medium' (<5%), of 'low'
function runLsReverseEngineering(capRegels, dnbTariefKey, tarieven, gekozenKw) {
  if (!capRegels || capRegels.length === 0 || !dnbTariefKey || !gekozenKw) return 'low';
  const lsTarief = tarieven[`${dnbTariefKey}|LS`];
  if (!lsTarief) return 'low';
  const afwijkingen = [];
  for (const r of capRegels) {
    const dagen = dagenTussen(r.van, r.tot);
    if (!dagen) continue;
    const implKw = r.bedragExclBtw / (lsTarief.maandpiek_eur_kw_jaar * dagen / 365);
    afwijkingen.push(Math.abs(implKw - gekozenKw) / gekozenKw);
  }
  if (afwijkingen.length === 0) return 'low';
  const gem = afwijkingen.reduce((a, b) => a + b, 0) / afwijkingen.length;
  if (gem < 0.02) return 'high';
  if (gem < 0.05) return 'medium';
  return 'low';
}

function buildPeriodeAnalyse(capRegels, dnbTariefKey, tarieven) {
  const periodes = [];
  const lsTarief = dnbTariefKey ? tarieven[`${dnbTariefKey}|LS`] : null;
  const msTarief = dnbTariefKey ? tarieven[`${dnbTariefKey}|MS`] : null;
  if (!capRegels || !Array.isArray(capRegels)) return periodes;
  for (const r of capRegels) {
    const dagen = dagenTussen(r.van, r.tot);
    const lsImplKw = (lsTarief && dagen) ? r.bedragExclBtw / (lsTarief.maandpiek_eur_kw_jaar * dagen / 365) : null;
    const msImplKw = (msTarief && dagen) ? r.bedragExclBtw / (msTarief.maandpiek_eur_kw_jaar * dagen / 365) : null;
    periodes.push({
      van: r.van, tot: r.tot, dagen,
      bedrag_eur: r.bedragExclBtw,
      ls_impliciet_kw: lsImplKw !== null ? Math.round(lsImplKw * 100) / 100 : null,
      ms_impliciet_kw: msImplKw !== null ? Math.round(msImplKw * 100) / 100 : null,
      jaartarief_ls_eur_kw: lsTarief ? lsTarief.maandpiek_eur_kw_jaar : null,
      jaartarief_ms_eur_kw: msTarief ? msTarief.maandpiek_eur_kw_jaar : null
    });
  }
  return periodes;
}

function detectSpanningsniveau({
  expliciet,                  // wat AI uit factuur las (kan al "MS"/"LS" zijn)
  capaciteitstariefRegels,
  dnbTariefKey,
  tarieven,
  toegangsvermogenKw,
  heeftProportioneelKwh,      // boolean: kenmerk LS
  factuurOud,
  tariefjaarMatch             // { match: 'exact'|'aangrenzend_jaar'|'overspant_jaargrens'|'ander_tariefjaar' }
}) {
  const periodes = buildPeriodeAnalyse(capaciteitstariefRegels, dnbTariefKey, tarieven);

  // RE alleen vertrouwen als tariefjaar matcht referentie binnen ± 1 jaar
  const reBetrouwbaar = !factuurOud && tariefjaarMatch && 
                        ['exact', 'aangrenzend_jaar', 'overspant_jaargrens'].includes(tariefjaarMatch.match);

  // Stap 1: Expliciet vermeld op factuur
  if (expliciet === 'MS' || expliciet === 'HS' || expliciet === 'MV' ||
      /hoogspann|moyenne.tension/i.test(expliciet || '')) {
    return mkResult('MS', 'high', 'expliciet_in_factuur', periodes, factuurOud, tariefjaarMatch);
  }
  if (expliciet === 'LS' || expliciet === 'BT' ||
      /laagspann|basse.tension/i.test(expliciet || '')) {
    return mkResult('LS', 'high', 'expliciet_in_factuur', periodes, factuurOud, tariefjaarMatch);
  }

  // Stap 2: Toegangsvermogen-indicator
  if (typeof toegangsvermogenKw === 'number') {
    if (toegangsvermogenKw >= 100) {
      return mkResult('MS', 'medium', 'toegangsvermogen_>=_100kW', periodes, factuurOud, tariefjaarMatch);
    }
    if (toegangsvermogenKw <= 56) {
      let conf = 'medium';
      let reden = 'toegangsvermogen_<=_56kW';
      if (heeftProportioneelKwh) reden += '_+_proportioneel_kwh';
      if (reBetrouwbaar) {
        const re = runLsReverseEngineering(capaciteitstariefRegels, dnbTariefKey, tarieven, toegangsvermogenKw);
        if (re === 'high') {
          conf = 'high';
          reden += '_+_LS_RE_match';
        }
      } else if (capaciteitstariefRegels && capaciteitstariefRegels.length > 0) {
        reden += '_(RE_skipped:_' + (factuurOud ? 'factuur_oud' : tariefjaarMatch.match) + ')';
      }
      return mkResult('LS', conf, reden, periodes, factuurOud, tariefjaarMatch);
    }
    // 56 < kW < 100: grijze zone, val door naar stap 3
  }

  // Stap 3: LS reverse engineering zonder toegangsvermogen — alleen bij betrouwbaar tariefjaar
  if (reBetrouwbaar && capaciteitstariefRegels && capaciteitstariefRegels.length > 0 && dnbTariefKey && toegangsvermogenKw) {
    const conf = runLsReverseEngineering(capaciteitstariefRegels, dnbTariefKey, tarieven, toegangsvermogenKw);
    if (conf !== 'low') {
      return mkResult('LS', conf, 'LS_reverse_engineering', periodes, factuurOud, tariefjaarMatch);
    }
  }

  // Stap 4: Niets sluitend
  return mkResult(null, 'low', 'onbepaald', periodes, factuurOud, tariefjaarMatch);
}

function mkResult(niveau, confidence, methode, periodes, factuurOud, tariefjaarMatch) {
  let opmerking;
  if (niveau === null) {
    opmerking = 'Spanningsniveau niet sluitend te bepalen — manuele validatie vereist';
  } else if (factuurOud && /reverse_engineering|RE_match/.test(methode)) {
    opmerking = `${niveau} bepaald via ${methode}. ⚠ Factuur > 18 mnd oud — RE niet 100% betrouwbaar tegen huidige tarieven.json.`;
  } else if (tariefjaarMatch && tariefjaarMatch.match === 'ander_tariefjaar' && /reverse_engineering|RE_match/.test(methode)) {
    opmerking = `${niveau} bepaald via ${methode}. ⚠ ${tariefjaarMatch.opmerking}`;
  } else {
    opmerking = `${niveau} bepaald via ${methode}.`;
  }
  return {
    spanningsniveau_gedetecteerd: niveau,
    detectie_methode: methode,
    detectie_confidence: confidence,
    periodes,
    consistentie_check: opmerking
  };
}

// ─── Sumcheck (consistentievalidatie) ─────────────────────────────────────────
function consistentieCheck(parsed) {
  const e = parseFloat(parsed.totaalEnergieExclBtw) || 0;
  const d = parseFloat(parsed.totaalDistributieExclBtw) || 0;
  const h = parseFloat(parsed.totaalHeffingenExclBtw) || 0;
  const c = parseFloat(parsed.totaalCapaciteitExclBtw) || 0;
  const totaal = parseFloat(parsed.totaalExclBtw) || 0;

  const som = e + d + h + c;
  const delta = som - totaal;
  const deltaPct = totaal > 0.01 ? Math.abs(delta) / totaal : 0;

  // v1.4.2: BRUTO periode-kost zonder capaciteit-dubbeltelling. Het capaciteitstarief
  // is (bij vrijwel elke leverancier) een SUBSET van de distributiekosten, geen extra
  // groep. Het bij e+d+h optellen telt het twee keer — dat produceerde bv. € 3.599,94
  // i.p.v. € 3.354,69 zodra de voorschot-correctie deze som als totaal overnam.
  const somZonderCap = e + d + h;
  const deltaZonderCap = somZonderCap - totaal;

  const result = {
    sum_componenten: Math.round(som * 100) / 100,          // e+d+h+c (legacy, kan c dubbel tellen)
    sum_bruto: Math.round(somZonderCap * 100) / 100,       // e+d+h — capaciteit als subset
    totaal_factuur: totaal,
    delta_eur: Math.round(delta * 100) / 100,
    delta_pct: Math.round(deltaPct * 1000) / 10,
    delta_bruto_eur: Math.round(deltaZonderCap * 100) / 100
  };

  // v1.4.3: het CONTRACT is nu eenduidig — er zijn drie optelbare groepen
  // (energie + distributie + heffingen) en capaciteit is een SUBSET van distributie.
  // De sumcheck rekent dus op sum_bruto (e+d+h). Zit de capaciteit uitzonderlijk toch
  // NIET in de distributie, dan valt e+d+h+c samen met het totaal — dat detecteren we
  // apart (CAPACITEIT_APART) i.p.v. het stil dubbel te tellen.
  const deltaBrutoPct = totaal > 0.01 ? Math.abs(deltaZonderCap) / totaal : 0;
  result.delta_pct_bruto = Math.round(deltaBrutoPct * 1000) / 10;
  result.capaciteit_subset_ok = (c <= d + Math.max(0.5, d * 0.01));

  if (totaal === 0 && somZonderCap === 0) {
    result.status = 'leeg_geen_check';
    result.opmerking = 'Geen bedragen — sumcheck overgeslagen.';
    return result;
  }
  if (deltaBrutoPct < 0.01) {
    result.status = 'OK';
    result.opmerking = `Energie+distributie+heffingen ≈ totaalExclBtw (${result.delta_pct_bruto}% afwijking). Capaciteit is subset van distributie.`;
  } else if (deltaPct < 0.01) {
    // e+d+h+c klopt wél → deze leverancier rapporteert capaciteit náást distributie.
    result.status = 'CAPACITEIT_APART';
    result.opmerking = `Capaciteit blijkt GEEN subset van distributie bij deze leverancier: e+d+h+c ≈ totaal. Som gecorrigeerd.`;
    result.sum_bruto = result.sum_componenten;
  } else if (!result.capaciteit_subset_ok) {
    result.status = 'AFWIJKING';
    result.opmerking = `Capaciteit (€${c}) > distributie (€${d}) — dat kan niet: capaciteit hoort een subset van de nettarieven te zijn. Scan onbetrouwbaar.`;
  } else {
    result.status = 'AFWIJKING';
    result.opmerking = `Som e+d+h wijkt €${result.delta_bruto_eur} af van het gelezen totaal (€${totaal}) — mogelijk voorschotten, of een component/totaal verkeerd gelezen.`;
  }
  return result;
}

// ─── v1.4.4: rekenkundige validatie van de factuurregels ─────────────────────
// Layout-ONAFHANKELIJK: deze check herkent geen kopjes of secties, ze rekent enkel.
// Daarom werkt ze bij elke leverancier, ongeacht hoe de factuur is ingedeeld.
//   1. per regel: aantal × eenheidsprijs ≈ bedrag_excl
//   2. som van alle regels = de bruto periodekost (ground truth, onafhankelijk van
//      welk "totaal" het model onderaan koos — netto saldo, voorschotten, enz.)
// Een misread is zo geen "ander getal" maar een GEBROKEN VERGELIJKING, en we weten
// meteen wélke regel fout is.
function regelsCheck(parsed) {
  const R = Array.isArray(parsed._factuurRegels) ? parsed._factuurRegels : [];
  const out = { aanwezig: R.length > 0, aantal_regels: R.length, foute_regels: [], ok: false };
  if (!R.length) { out.reden = 'geen _factuurRegels geleverd'; return out; }

  let som = 0;
  const g = { energie: 0, distributie: 0, heffing: 0 };
  let capaciteit = 0;
  R.forEach((r, i) => {
    const b = parseFloat(r && r.bedrag_excl);
    if (!isFinite(b)) {
      out.foute_regels.push({ i, omschrijving: (r && r.omschrijving) || '?', reden: 'bedrag_excl ontbreekt of is geen getal' });
      return;
    }
    som += b;
    if (g[r.groep] !== undefined) g[r.groep] += b;
    if (r.is_capaciteit === true) capaciteit += b;
    const a = parseFloat(r.aantal), p = parseFloat(r.eenheidsprijs);
    if (isFinite(a) && isFinite(p)) {
      // v1.4.5: EENHEID-BEWUSTE controle. Veel nettarieven staan als JAARTARIEF
      // (€/kVA/jaar, €/kW/jaar, €/jaar) en worden pro rata over de factuurperiode
      // gerekend. Een naïeve aantal × prijs gaf daar een VALS ALARM: 98 kVA × 35,18
      // = € 3.448 terwijl de factuur (terecht) € 283,36 toont — dat is 30/365 ervan.
      const pe = String(r.prijs_eenheid || '').toLowerCase();
      const perJaar = /\/\s*jaar|\/\s*year|\/j\b/.test(pe);
      const dagen = parseFloat(r.periode_dagen);
      const eenh = String(r.eenheid || '').toLowerCase();
      let verwacht, formule;
      if (perJaar && eenh.indexOf('dag') === 0) {
        verwacht = p * a / 365; formule = 'eenheidsprijs × dagen / 365';
      } else if (perJaar && isFinite(dagen) && dagen > 0) {
        verwacht = a * p * dagen / 365; formule = 'aantal × eenheidsprijs × dagen / 365';
      } else if (perJaar) {
        verwacht = null;   // jaartarief zonder dagental → niet controleerbaar, niet flaggen
      } else {
        verwacht = a * p; formule = 'aantal × eenheidsprijs';
      }
      if (verwacht !== null) {
        const tol = Math.max(0.02, Math.abs(b) * 0.01);   // 1 cent-ruis + 1% marge
        if (Math.abs(verwacht - b) > tol) {
          out.foute_regels.push({
            i, omschrijving: r.omschrijving, aantal: a, eenheidsprijs: p,
            prijs_eenheid: r.prijs_eenheid || null, periode_dagen: isFinite(dagen) ? dagen : null,
            bedrag: b, verwacht: Math.round(verwacht * 100) / 100,
            reden: formule + ' ≠ bedrag_excl'
          });
        }
      } else {
        out.niet_controleerbaar = (out.niet_controleerbaar || 0) + 1;
      }
    }
  });

  out.som_regels        = Math.round(som * 100) / 100;
  out.groep_energie     = Math.round(g.energie * 100) / 100;
  out.groep_distributie = Math.round(g.distributie * 100) / 100;
  out.groep_heffing     = Math.round(g.heffing * 100) / 100;
  out.capaciteit_regels = Math.round(capaciteit * 100) / 100;

  const tot = parseFloat(parsed.totaalExclBtw) || 0;
  out.totaal_gelezen    = tot;
  out.delta_som_totaal  = Math.round((out.som_regels - tot) * 100) / 100;
  // Informatief: bij een afrekening WIJKT dit legitiem af (model las het netto saldo).
  // De regels blijven dan correct; enkel het gelezen totaal is de verkeerde kandidaat.
  out.som_matcht_totaal = tot > 0.01 && Math.abs(out.delta_som_totaal) / tot < 0.01;

  // 'ok' hangt ENKEL af van de rekenkundige integriteit van de regels zelf —
  // NIET van het gelezen totaal (dat mag bij een afrekening afwijken).
  out.ok = out.foute_regels.length === 0 && out.som_regels > 0;
  if (!out.ok && !out.reden) out.reden = `${out.foute_regels.length} regel(s) rekenen niet op`;
  return out;
}

// ─── Hoofdfunctie ────────────────────────────────────────────────────────────
// ─── v1.4.7: VOORSCHOTFACTUUR-DETECTIE ───────────────────────────────────────
// Een voorschotfactuur parst wél EAN/adres/DNB/leverancier, maar géén verbruik,
// géén netkosten-detail en géén maandpiek. Zonder gate bouwt de schil daar tóch een
// baseCase mee en annualiseert het voorschotbedrag ×365/dagen → stil verkeerde marge/
// heatmap (dezelfde klasse als de dubbele-annualisatie-regressie van 03-08).
// Deze check is DETERMINISTISCH (op de gestructureerde output), naast de LLM-vlag.
// ANTI-REGRESSIE: een echte (jaar)afrekening heeft verbruik ÉN netkosten → is_voorschot
// wordt geforceerd op false, ongeacht de LLM-vlag → exact het bestaande pad.
function _voorschotPeriodeDagen(van, tot) {
  if (!van || !tot) return null;
  var a = new Date(van), b = new Date(tot);
  if (isNaN(a) || isNaN(b)) return null;
  var d = Math.round((b - a) / 86400000);
  return (d >= 0 && d < 3660) ? d : null;
}
// v1.5.x (Johan): sommen uit de (rekenkundig geverifieerde) factuurregels — de sterkste bron van waarheid.
//   afnameKwhLijn = som van de ECHTE afname-verbruiksregels (eenheid kWh, aantal>0), ZONDER injectie/teruglevering
//   en ZONDER groene-stroom/WKC-certificaatregels (die dragen soms hetzelfde kWh-getal → dubbeltelling vermijden).
function _lijnSommen(regels) {
  const out = { groep: { energie: 0, distributie: 0, heffing: 0 }, somAlle: 0, afnameKwhLijn: 0 };
  if (!Array.isArray(regels)) return out;
  const injRe = /injec|teruglever|teruggelever/i;
  const certRe = /certificaat|groene\s*stroom|warmtekracht|\bgsc\b|\bwkc\b/i;
  regels.forEach(r => {
    if (!r) return;
    const b = Number(r.bedrag_excl) || 0; out.somAlle += b;
    if (out.groep[r.groep] != null) out.groep[r.groep] += b;
    const eenh = String(r.eenheid || '').toLowerCase();
    const oms = String(r.omschrijving || '');
    if (/wh/.test(eenh) && Number(r.aantal) > 0 && r.is_capaciteit !== true && !injRe.test(oms) && !certRe.test(oms)) {
      out.afnameKwhLijn += Number(r.aantal);
    }
  });
  return out;
}
function detecteerVoorschot(parsed) {
  var lc = function (s) { return String(s == null ? '' : s).toLowerCase(); };
  var regels = Array.isArray(parsed._factuurRegels) ? parsed._factuurRegels : [];
  var energieRegels = regels.filter(function (r) { return r && r.groep === 'energie' && (+r.aantal > 0) && /wh/i.test(lc(r.eenheid)); });
  var heeftVerbruik = (+parsed.afnameKwh > 0) || (+parsed.injectieKwh > 0) || energieRegels.length > 0;
  var netRegels = regels.filter(function (r) { return r && (r.groep === 'distributie' || r.groep === 'heffing') && (+r.bedrag_excl) !== 0; });
  var heeftNetkosten = (+parsed.totaalDistributieExclBtw > 0) || (+parsed.totaalHeffingenExclBtw > 0) || netRegels.length > 0;
  // Afrekening-veiligheid: verbruik + netkosten aanwezig → nooit een voorschotfactuur.
  if (heeftVerbruik && heeftNetkosten) return { is_voorschot: false, voorschot_reden: null };
  var redenen = [];
  var llm = (parsed.is_voorschot === true);
  if (llm) redenen.push('als voorschot-/tussentijdse factuur herkend');
  if (!heeftVerbruik) redenen.push('geen verbruiks-/meterstandregels');
  var dagen = _voorschotPeriodeDagen(parsed.periodeVan, parsed.periodeTot);
  var kortGeenNet = (dagen != null && dagen <= 35 && !heeftNetkosten);
  if (kortGeenNet) redenen.push('periode ≤ 35 dagen zonder netkosten-detail');
  var bron = parsed._aansluitvermogenBron || {};
  var geenPiek = !(bron && bron.maandpiekKw != null);
  if (geenPiek && !heeftNetkosten) redenen.push('geen maandpiek');
  // Beslissing: de LLM-vlag, óf het structurele patroon (geen verbruik + korte periode zonder netkosten).
  var structureel = (!heeftVerbruik) && kortGeenNet;
  var isV = llm || structureel;
  return { is_voorschot: !!isV, voorschot_reden: isV ? redenen.join('; ') : null };
}
// v1.6.0 (Johan): DETERMINISTISCHE EAN-SCAN in de PDF zelf (geen extra library). We inflaten de content-streams
// (FlateDecode via zlib), nemen de letterlijke tekst-operanden (...) in volgorde en zoeken daar 18-cijferige EAN's
// (54…, eventueel met spaties/punten gegroepeerd). Enkel EAN's met een geldig GS1-controlecijfer tellen. Werkt niet bij
// PDF's met glyph-gecodeerde fonts of scans — dan levert het gewoon niets op (de AI-extractie blijft leidend).
function _gs1Ok(d) {
  if (!/^\d{18}$/.test(d)) return false;
  let som = 0;
  for (let i = 0; i < 17; i++) { const n = +d[16 - i]; som += (i % 2 === 0) ? n * 3 : n; }
  return ((10 - (som % 10)) % 10) === +d[17];
}
function _pdfLiteralTekst(str) {
  // verzamel (…)-strings (met escapes) in volgorde; hex-strings <…> enkel als ze ASCII-cijfers coderen
  let out = '', i = 0;
  while (i < str.length) {
    const c = str[i];
    if (c === '(') {
      let diep = 1, j = i + 1, buf = '';
      while (j < str.length && diep > 0) {
        const ch = str[j];
        if (ch === '\\') { const nx = str[j + 1]; if (/[0-7]/.test(nx)) { const m = str.slice(j + 1, j + 4).match(/^[0-7]{1,3}/)[0]; buf += String.fromCharCode(parseInt(m, 8)); j += 1 + m.length; continue; } buf += ({ n: '\n', r: '\r', t: '\t' })[nx] || nx || ''; j += 2; continue; }
        if (ch === '(') diep++; else if (ch === ')') { diep--; if (diep === 0) break; }
        buf += ch; j++;
      }
      out += buf; i = j + 1; continue;
    }
    if (c === '<' && str[i + 1] !== '<') {
      const e = str.indexOf('>', i + 1);
      if (e > i && e - i < 200) { const hx = str.slice(i + 1, e).replace(/\s+/g, ''); if (/^(3[0-9]|20)+$/.test(hx)) { for (let k = 0; k + 1 < hx.length; k += 2) out += String.fromCharCode(parseInt(hx.slice(k, k + 2), 16)); } i = e + 1; continue; }
    }
    if (c === 'E' && str[i + 1] === 'T') out += ' ';   // einde tekstblok → scheiding
    i++;
  }
  return out;
}
function _pdfEanScan(files) {
  const zlib = require('zlib');
  const gevonden = new Set();
  for (const f of (Array.isArray(files) ? files : [])) {
    if (!f || !f.base64 || (f.mediaType && f.mediaType !== 'application/pdf')) continue;
    let buf; try { buf = Buffer.from(String(f.base64).replace(/^data:[^,]*,/, ''), 'base64'); } catch (e) { continue; }
    if (!buf || buf.length < 8 || buf.length > 25 * 1024 * 1024) continue;
    const raw = buf.toString('latin1');
    const teksten = [raw];
    let pos = 0, n = 0;
    while (n < 4000) {
      const s0 = raw.indexOf('stream', pos); if (s0 < 0) break;
      let st = s0 + 6; if (raw[st] === '\r') st++; if (raw[st] === '\n') st++;
      const e0 = raw.indexOf('endstream', st); if (e0 < 0) break;
      const chunk = buf.subarray(st, e0);
      try { teksten.push(zlib.inflateSync(chunk).toString('latin1')); } catch (e) { try { teksten.push(zlib.inflateRawSync(chunk.subarray(2)).toString('latin1')); } catch (e2) {} }
      pos = e0 + 9; n++;
    }
    for (const t0 of teksten) {
      // v1.6.1 (Johan 19-10): FIX valse EAN uit fontdefinities — een /Widths-array (bv. Tahoma: 546 546 546 546 546 546 …
      //   = de breedte van de cijfers 0–9) gaf aaneengeschoven «546546546546546546», dat toevallig de GS1-controle haalt.
      //   (a) /Widths- en /W-arrays (en andere niet-tekst-getallenreeksen in [ ]) eerst wissen; (b) enkel Belgische
      //   aansluitings-EAN's (prefix 5414) aanvaarden.
      const t = String(t0).replace(/\/(?:Widths|W|W2|DW|BBox|FontBBox|Matrix|MediaBox|CropBox|Rect|Domain|Range|Decode|Encode|Size|Index|ColorSpace)\s*\[[^\]]*\]/g, ' ');
      const lit = _pdfLiteralTekst(t);
      for (const bron of [lit, lit.replace(/[\s.]/g, '')]) {
        const re = /5\s?4\s?1\s?4(?:[\s.]?\d){14}/g; let m;
        while ((m = re.exec(bron))) { const d = m[0].replace(/\D/g, ''); if (_gs1Ok(d)) gevonden.add(d); }
      }
    }
  }
  return Array.from(gevonden);
}

async function run({ files, postcodes, tarieven, apiKey, model, retries = 2 }) {
  if (!apiKey) throw new Error('ANTHROPIC_API_KEY niet beschikbaar');
  if (!Array.isArray(files) || files.length === 0) throw new Error('Geen bestanden meegegeven');
  if (!postcodes || typeof postcodes !== 'object') throw new Error('postcodes lookup niet beschikbaar');
  if (!tarieven || typeof tarieven !== 'object') throw new Error('tarieven lookup niet beschikbaar');

  let usedMaxTokens = 0;   // 1.6.3: verdubbelt na een afgekapt antwoord
  let usedModel = model || process.env.FACTUUR_MODEL || 'claude-sonnet-5-5';   // 1.6.2: let — kan wisselen bij een uitgefaseerd model
  const t0 = Date.now();

  // Stap 1: AI-extractie met GEVALIDEERDE retry (v1.4.4).
  // Vroeger werd enkel opnieuw geprobeerd bij een crash/timeout; een fout-maar-
  // geldig-ogend antwoord werd gewoon aanvaard. Nu: genereren → VERIFIËREN → pas
  // aanvaarden als de regels rekenkundig kloppen. Het model haalt dezelfde factuur
  // soms wél en soms niet correct (variantie), dus een geverifieerde herkansing lost
  // dat op. Systematische misreads blijven falen — die eindigen met een eerlijke
  // vlag i.p.v. een stil verkeerd cijfer.
  let aiResult, parsed, lastError, regels = null;
  let besteParsed = null, besteRegels = null;
  for (let attempt = 0; attempt <= retries; attempt++) {
    try {
      aiResult = await callAnthropic({ apiKey, model: usedModel, files, ...(usedMaxTokens ? { maxTokens: usedMaxTokens } : {}) });
      const kandidaat = parseJsonResponse(aiResult.rawText);
      const rc = regelsCheck(kandidaat);
      if (rc.ok) { parsed = kandidaat; regels = rc; if (attempt > 0) console.log(`[extract] poging ${attempt + 1} geslaagd na gefaalde regelcontrole`); break; }
      if (!besteParsed) { besteParsed = kandidaat; besteRegels = rc; }
      lastError = new Error(`regelcontrole faalde: ${rc.reden || rc.foute_regels.length + ' foute regel(s)'}`);
      console.warn(`[extract] poging ${attempt + 1}/${retries + 1}: ${lastError.message} — opnieuw proberen`);
    } catch (e) {
      lastError = e;
      console.warn(`[extract] poging ${attempt + 1}/${retries + 1} mislukt: ${e.message}`);
      if (e && e.maxTokens && e.maxTokens < 32000) usedMaxTokens = Math.min(32000, e.maxTokens * 2);   // 1.6.3
      if (_isModelWeg(e)) {   // 1.6.2: model uitgefaseerd → actueel model kiezen; deze poging telt niet mee
        const nieuw = await kiesActueelModel(apiKey, usedModel);
        if (nieuw && nieuw !== usedModel) { console.warn(`[extract] model ${usedModel} bestaat niet meer → ${nieuw}`); usedModel = nieuw; attempt--; continue; }
      }
    }
  }
  if (!parsed) {
    if (besteParsed) {
      parsed = besteParsed; regels = besteRegels;
      console.warn('[extract] geen enkele poging doorstond de regelcontrole — beste poging gebruikt, scan wordt geflagd als onbetrouwbaar');
    } else {
      throw new Error(`Extractie mislukt na ${retries + 1} pogingen: ${lastError ? lastError.message : 'onbekende fout'}`);
    }
  }

  // Stap 2: server-side validatie en aanrijking
  const _uncertain = Array.isArray(parsed._uncertain) ? [...parsed._uncertain] : [];
  const _provider_flags = Array.isArray(parsed._provider_flags) ? [...parsed._provider_flags] : [];

  // v1.4.4: eerlijk vlaggen wanneer geen enkele poging de regelcontrole doorstond.
  // De cijfers worden dan wél teruggegeven (beter dan niets), maar duidelijk gemarkeerd
  // als onbetrouwbaar — de wizard toont daarop een waarschuwing i.p.v. stil door te gaan.
  if (regels && !regels.ok) {
    if (!_provider_flags.includes('regelcontrole_gefaald')) _provider_flags.push('regelcontrole_gefaald');
    if (!_uncertain.includes('totaalExclBtw')) _uncertain.push('totaalExclBtw');
  }

  // 2a. DNB lookup
  const lookupAdres = parsed.leveringsadres || parsed.klantAdres || '';
  const dnbLookup = lookupDnb(lookupAdres, postcodes);
  let dnbFinal = parsed.dnb || dnbLookup.dnb;
  let dnbDiscrepancy = null;
  if (parsed.dnb && dnbLookup.dnb && parsed.dnb.trim() !== dnbLookup.dnb.trim()) {
    dnbDiscrepancy = `Factuur vermeldt '${parsed.dnb}', postcode-lookup geeft '${dnbLookup.dnb}'`;
    if (!_uncertain.includes('dnb_discrepancy')) _uncertain.push('dnb_discrepancy');
  }

  // 2b. Aansluitvermogen consolidatie
  const bron = parsed._aansluitvermogenBron || {};
  ['toegangsvermogenKw', 'maandpiekKw', 'capaciteitKw'].forEach(k => {
    if (bron[k] !== null && bron[k] !== undefined && typeof bron[k] !== 'number') {
      const n = parseFloat(bron[k]);
      bron[k] = isNaN(n) ? null : n;
    }
  });
  // v1.5.6 (Johan): factuurperiode robuust maken VÓÓR de per-dag-correctie (÷dagen) én vóór de client-annualisatie
  //   (ek.html leest parsed.periodeTot) → een mislezen einddatum (37 i.p.v. 30 dagen) verstoort toegangsvermogen/afname niet meer.
  try { const _pn = normaliseerPeriode(parsed); if (_pn) _provider_flags.push('periode_norm:' + _pn.dagen_rauw + '→' + _pn.dagen_norm); } catch (e) {}
  // v1.4.6: per-dag-vermogen-correctie VÓÓR de consolidatie, zodat de gekozen kW/kVA klopt.
  const _pdTariefKey = dnbFinal ? DNB_TO_TARIEF_KEY[dnbFinal] : null;
  const _pdInfo = corrigeerPerDagVermogen(parsed, bron, _pdTariefKey, tarieven);
  if (_pdInfo) {
    parsed._perDagVermogen = _pdInfo;
    _provider_flags.push('per_dag_vermogen:' + _pdInfo.gecorrigeerd.map(g => g.post).join(','));
  }
  const kandidaten = [bron.toegangsvermogenKw, bron.maandpiekKw, bron.capaciteitKw]
    .filter(v => typeof v === 'number' && v > 0);
  let gekozenKw = null;
  let aansluitVermogenKva = parsed.aansluitVermogenKva;
  if (kandidaten.length > 0) {
    gekozenKw = Math.max(...kandidaten);
    const berekendKva = Math.round((gekozenKw / 0.95) * 10) / 10;
    if (typeof aansluitVermogenKva !== 'number' || aansluitVermogenKva === null) {
      aansluitVermogenKva = berekendKva;
    }
    bron.gekozenMaxKw = gekozenKw;
    bron.berekendKva = berekendKva;
    bron.cosphiGebruikt = 0.95;
    const idx = _uncertain.indexOf('aansluitVermogenKva');
    if (idx >= 0) _uncertain.splice(idx, 1);
  } else if (aansluitVermogenKva === null || aansluitVermogenKva === undefined) {
    if (!_uncertain.includes('aansluitVermogenKva')) _uncertain.push('aansluitVermogenKva');
  }
  // v1.5.2: CONSOLIDATIE — schrijf de gekozen factuurpiek (max van toegangsvermogen/maandpiek/capaciteit) terug naar
  //   het top-level baseCase.toegangsvermogenKw, zodat ALLE afnemers (EK, Kamino, CRM, simulator-flows) dezelfde
  //   piek zien i.p.v. terug te vallen op aansluitVermogenKva×0,9. ADDITIEF: enkel invullen als er nog geen
  //   expliciet top-level toegangsvermogen is (nooit een ingelezen waarde overschrijven).
  if ((parsed.toegangsvermogenKw == null || !(+parsed.toegangsvermogenKw > 0)) && gekozenKw != null && gekozenKw > 0) {
    parsed.toegangsvermogenKw = gekozenKw;
  }

  // 2b-bis. AFNAME-OVERREAD-GUARD (v1.5.x, Johan). VALKUIL: de LLM telt soms de verbruiksHISTORIEK-grafiek onderaan de
  //   factuur mee bij afnameKwh (en de kost) → een fysiek onmogelijke periode-afname. Deterministische na-check: de
  //   maximale periode-afname bij 100% loadfactor t.o.v. de gemeten piek/toegang = piek_kW × 24 × dagen. Ligt de gelezen
  //   afname dáárboven, dan is ze onmogelijk. We corrigeren dan naar de som van de ECHTE energie-verbruiksregels (piek+dal,
  //   rekenkundig geverifieerd) en corrigeren de kost-groepstotalen mee waar ze de regelsom fors overschrijden. Bij
  //   normale facturen zit de afname ruim onder de cap → guard is dormant → geen regressie.
  const _dagenNa = _voorschotPeriodeDagen(parsed.periodeVan, parsed.periodeTot);
  const _capKwNa = (gekozenKw && gekozenKw > 0) ? gekozenKw : ((bron && +bron.maandpiekKw > 0) ? +bron.maandpiekKw : 0);
  if (_dagenNa != null && _dagenNa > 0 && _capKwNa > 0) {
    const _maxAfname = _capKwNa * 24 * _dagenNa;                 // 100% loadfactor t.o.v. de gemeten piek/toegang
    const _afnameGelezen = Number(parsed.afnameKwh) || 0;
    if (_afnameGelezen > _maxAfname * 1.02) {                    // > 100% LF (2% marge) = fysiek onmogelijk
      // v1.5.4 (Johan): correctiebronnen in PRIORITEIT. De VALKUIL is dat de LLM de verbruiksHISTORIEK (12-13 maanden)
      //   optelt als "periode-afname" → na annualisatie in ek.html (×365/periodedagen) explodeert dat tot absurde MWh.
      //   Sterkste anker = piek+dal van DEZE periode (staan expliciet op de factuur, los van de historiekgrafiek).
      const _dn = (Number(parsed.afnameDagKwh) || 0) + (Number(parsed.afnameNachtKwh) || 0);
      const _ls = _lijnSommen(parsed._factuurRegels);
      let _corr = null, _corrBron = null;
      if (_dn > 0 && _dn <= _maxAfname * 1.02) { _corr = _dn; _corrBron = 'piek+dal'; }
      else if (_ls.afnameKwhLijn > 0 && _ls.afnameKwhLijn <= _maxAfname * 1.02) { _corr = _ls.afnameKwhLijn; _corrBron = 'regelsom'; }
      if (_corr != null) {
        _provider_flags.push('afname_overread_gecorrigeerd:' + Math.round(_afnameGelezen) + '->' + Math.round(_corr) + '(' + _corrBron + ')');
        parsed.afnameKwh = Math.round(_corr);
        // Kost-groepstotalen meecorrigeren naar de (geverifieerde) regelsommen wanneer ze de regelsom fors (>1,5×) overschrijden.
        if (regels && regels.ok) {
          if (_ls.groep.energie > 0 && Number(parsed.totaalEnergieExclBtw) > _ls.groep.energie * 1.5) parsed.totaalEnergieExclBtw = Math.round(_ls.groep.energie * 100) / 100;
          if (_ls.groep.distributie > 0 && Number(parsed.totaalDistributieExclBtw) > _ls.groep.distributie * 1.5) parsed.totaalDistributieExclBtw = Math.round(_ls.groep.distributie * 100) / 100;
          if (_ls.groep.heffing > 0 && Number(parsed.totaalHeffingenExclBtw) > _ls.groep.heffing * 1.5) parsed.totaalHeffingenExclBtw = Math.round(_ls.groep.heffing * 100) / 100;
          if (_ls.somAlle > 0 && Number(parsed.totaalExclBtw) > _ls.somAlle * 1.5) parsed.totaalExclBtw = Math.round(_ls.somAlle * 100) / 100;
        }
        // dag/nacht-splitsing wissen als ze niet meer bij de gecorrigeerde afname past (enkel als we NIET op piek+dal corrigeerden).
        if (_corrBron !== 'piek+dal' && ((Number(parsed.afnameDagKwh) || 0) + (Number(parsed.afnameNachtKwh) || 0) > parsed.afnameKwh * 1.2)) { parsed.afnameDagKwh = null; parsed.afnameNachtKwh = null; }
        console.warn(`[extract] afname-overread gecorrigeerd (${_corrBron}): ${Math.round(_afnameGelezen)} → ${parsed.afnameKwh} kWh (max ${Math.round(_maxAfname)} @100%LF, piek ${_capKwNa}kW × ${_dagenNa}d)`);
      } else {
        // Geen betrouwbaar anker → NOOIT de fysiek onmogelijke waarde bewaren (die belandt anders geannualiseerd in het rapport).
        //   Begrens op de fysieke max (100% LF) én vlag krachtig als onzeker zodat de wizard/adviseur het controleert.
        _provider_flags.push('afname_loadfactor_onmogelijk_capped:' + Math.round(_afnameGelezen) + '->' + Math.round(_maxAfname));
        parsed.afnameKwh = Math.round(_maxAfname);
        if (!_uncertain.includes('afnameKwh')) _uncertain.push('afnameKwh');
        console.warn(`[extract] afname loadfactor ONMOGELIJK, geen anker → begrensd op max ${Math.round(_maxAfname)} kWh (was ${Math.round(_afnameGelezen)}) — geflagd`);
      }
    }
  }

  // 2b-ter. PERIODE-RECONCILIATIE via tot_excl (v1.5.5, Johan). VALKUIL: sommige facturen leveren de ENERGIE-post (en de
  //   afname) als JAARcijfer — bv. een "jaarverbruik/jaartotaal"-lijn — terwijl distributie/heffingen én tot_excl de
  //   VERBRUIKSPERIODE (bv. één maand) betreffen (gemengde-periode-extractie; bv. Gerresheimer Momignies: energie €4,65M +
  //   afname 74,3 GWh JAARLIJKS, maar distr €127k / heffingen €105k / tot_excl €636k MAANDELIJKS). tot_excl is per definitie
  //   het periodetotaal (= energie + distributie + heffingen), dus de energie die de periode impliceert = tot_excl − distr −
  //   heffingen. Wijkt de gelezen energie daar FORS van af (>1,5×), dan is ze een verkeerde-periode-lezing → herschaal de
  //   energie naar het periode-bedrag en de afname met DEZELFDE factor (ze delen de periode-fout), tenzij de afname hierboven
  //   al door de overread-guard tot een fysiek plausibele periode-waarde is teruggebracht. Zo staan alle posten op één basis.
  //   ADDITIEF: bij een normale (mono-periode) factuur past de energie al bij tot_excl → guard dormant → geen regressie.
  (function () {
    const _tx = Number(parsed.totaalExclBtw) || 0;
    const _en = Number(parsed.totaalEnergieExclBtw) || 0;
    const _di = Number(parsed.totaalDistributieExclBtw) || 0;
    const _he = Number(parsed.totaalHeffingenExclBtw) || 0;
    if (!(_tx > 0 && _en > 0)) return;
    const _enImpl = _tx - _di - _he;                        // energie die het periodetotaal impliceert
    if (!(_enImpl > 0) || _en <= _enImpl * 1.5) return;     // energie past al bij de periode (of geen betrouwbaar anker) → niks doen
    const _afnOud = Number(parsed.afnameKwh) || 0;
    parsed.totaalEnergieExclBtw = Math.round(_enImpl * 100) / 100;
    // Afname enkel herschalen als ze NOG fysiek onmogelijk als periode-afname is (de overread-guard heeft ze dan niet al
    //   via piek+dal/regelsom naar een plausibele periode-waarde teruggebracht — die anker is nauwkeuriger, dus voorrang).
    //   De afname (kWh) schaalt op TIJD (periode/jaar = dagen/365), niet op de energie-kostfactor: zo blijft het
    //   geannualiseerde jaarvolume exact gelijk aan het oorspronkelijk ingelezen jaarcijfer.
    const _maxAfnamePer = (_dagenNa != null && _dagenNa > 0 && _capKwNa > 0) ? (_capKwNa * 24 * _dagenNa) : 0;
    let _afnNieuw = _afnOud;
    if (_afnOud > 0 && _dagenNa != null && _dagenNa > 0 && (!(_maxAfnamePer > 0) || _afnOud > _maxAfnamePer * 1.02)) {
      _afnNieuw = Math.round(_afnOud * _dagenNa / 365);      // jaarcijfer → periode (tijd-evenredig)
      parsed.afnameKwh = _afnNieuw;
    }
    _provider_flags.push('periode_reconciliatie:energie ' + Math.round(_en) + '->' + Math.round(_enImpl) + (_afnNieuw !== _afnOud ? (',afname ' + Math.round(_afnOud) + '->' + _afnNieuw) : ''));
    console.warn(`[extract] periode-reconciliatie: energie ${Math.round(_en)}→${Math.round(_enImpl)} (= tot_excl−distr−heffingen)` + (_afnNieuw !== _afnOud ? `, afname ${Math.round(_afnOud)}→${_afnNieuw} (×${(_dagenNa/365).toFixed(3)} = periode/jaar)` : ', afname ongewijzigd (al plausibel)'));
  })();

  // 2c. Leeftijdscheck + tariefjaar-analyse
  const leeftijd = isFactuurOud(parsed.factuurDatum);
  if (leeftijd.oud) {
    _provider_flags.push(`factuur_oud_${leeftijd.leeftijdMaanden}_maanden`);
  }
  const tariefjaarMatch = evalTariefjaarMatch(parsed.periodeVan, parsed.periodeTot);
  if (tariefjaarMatch.match === 'ander_tariefjaar') {
    _provider_flags.push(`periode_ander_tariefjaar:${Object.keys(tariefjaarMatch.jaren || {}).join(',')}`);
  } else if (tariefjaarMatch.match === 'overspant_jaargrens') {
    _provider_flags.push(`periode_overspant_jaargrens:${Object.keys(tariefjaarMatch.jaren || {}).join(',')}`);
  }

  // 2d. Spanningsniveau-detectie
  const dnbTariefKey = dnbFinal ? DNB_TO_TARIEF_KEY[dnbFinal] : null;
  const heeftProportioneelKwh = (parseFloat(parsed.totaalDistributieExclBtw) || 0) > 0 &&
                                 (parseFloat(parsed.afnameKwh) || 0) > 0;
  const capaciteitAnalyse = detectSpanningsniveau({
    expliciet: parsed.spanningsniveau,
    capaciteitstariefRegels: parsed._capaciteitstariefRegels || [],
    dnbTariefKey,
    tarieven,
    toegangsvermogenKw: gekozenKw,
    heeftProportioneelKwh,
    factuurOud: leeftijd.oud,
    tariefjaarMatch
  });

  let spanningsniveauFinal = capaciteitAnalyse.spanningsniveau_gedetecteerd || parsed.spanningsniveau || null;
  if (spanningsniveauFinal && capaciteitAnalyse.detectie_confidence !== 'low') {
    const idx = _uncertain.indexOf('spanningsniveau');
    if (idx >= 0) _uncertain.splice(idx, 1);
  }

  // 2e. factuurType bepaling
  let factuurType = parsed.factuurType || null;
  if (!factuurType) {
    const afn = parseFloat(parsed.afnameKwh) || 0;
    const inj = parseFloat(parsed.injectieKwh) || 0;
    if (afn === 0 && inj > 0) factuurType = 'injectie';
    else if (afn > 0 && inj > 0 && inj / afn > 0.05) factuurType = 'gemengd';
    else if (afn > 0) factuurType = 'afname';
    else factuurType = 'afname';
  }

  // 2f. pvKwpAanwezig: strict number|null
  let pvKwp = parsed.pvKwpAanwezig;
  if (pvKwp !== null && pvKwp !== undefined && typeof pvKwp !== 'number') {
    if (typeof pvKwp === 'string' && !_provider_flags.includes(`pvKwpAanwezig_string:${pvKwp}`)) {
      _provider_flags.push(`pvKwpAanwezig_string:${pvKwp}`);
    }
    pvKwp = null;
  }

  // 2g. Sumcheck consistentie
  const consistentie = consistentieCheck(parsed);

  // 2g-bis. Afrekening/voorschot-reconciliatie (v1.3).
  // Op een AFREKENING/SLOTFACTUUR wordt soms het NETTO te betalen saldo (na
  // aftrek van reeds betaalde voorschotten) als totaalExclBtw/totaalInclBtw
  // gelezen i.p.v. de TOTALE kost. De som van de kost-componenten
  // (energie+distributie+heffingen+capaciteit) is de bruto periode-kost en is
  // onafhankelijk van voorschotten. Wanneer die som de gelezen totaalExclBtw
  // duidelijk overschrijdt (>5%) ÉN er een voorschot-indicatie is — en het géén
  // capaciteit-dubbeltelling betreft — corrigeren we naar de bruto totale kost.
  // De simulatie vergelijkt periodekost vs simulatiekost; een netto saldo (na
  // voorschotten) zou die vergelijking systematisch onderschatten.
  let totaalExclBtwFinal = parseFloat(parsed.totaalExclBtw);
  if (!isFinite(totaalExclBtwFinal)) totaalExclBtwFinal = 0;
  let totaalInclBtwFinal = (parsed.totaalInclBtw !== null && parsed.totaalInclBtw !== undefined && isFinite(parseFloat(parsed.totaalInclBtw)))
    ? parseFloat(parsed.totaalInclBtw) : null;
  let voorschotCorrectie = null;

  // v1.4.3 FIX: altijd de BRUTO som = energie + distributie + heffingen (capaciteit is
  // een subset van distributie, geen aparte groep). Voorheen stond hier sum_componenten
  // (= e+d+h+c), wat de capaciteit dubbel telde: de "gecorrigeerde" totale kost werd
  // stelselmatig te hoog (€ 3.599,94 i.p.v. het echte € 3.354,69) en de onderhandelings-
  // marge dus € 246 te groot. consistentieCheck zet sum_bruto zelf gelijk aan e+d+h+c
  // in het uitzonderlijke geval dat een leverancier capaciteit náást distributie zet
  // (status CAPACITEIT_APART), dus hier volstaat sum_bruto altijd.
  // v1.4.4: de SOM VAN DE REGELS is de sterkste bron van waarheid — ze is rekenkundig
  // geverifieerd (aantal × prijs = bedrag) en volledig onafhankelijk van welk "totaal"
  // het model onderaan de factuur koos. Enkel als de regels ontbreken/niet kloppen
  // vallen we terug op de groepssom e+d+h.
  const somComponenten = (regels && regels.ok && regels.som_regels > 0)
    ? regels.som_regels
    : consistentie.sum_bruto;                                     // e+d+h (capaciteit = subset)
  const voorschotIncl = parseFloat(parsed.voorschottenInclBtw) || 0;
  const heeftVoorschotIndicatie = voorschotIncl > 0 ||
    factuurType === 'regularisatie' ||
    /afreken|slotfactuur|regularisat|voorschot/i.test(parsed._provider_notes || '');
  const deltaSomTotaal = somComponenten - totaalExclBtwFinal;      // >0 => totaal te laag gelezen
  const relAfwijking = totaalExclBtwFinal > 0.01 ? (deltaSomTotaal / totaalExclBtwFinal) : 0;

  if (consistentie.status === 'AFWIJKING' &&
      deltaSomTotaal > 0 && relAfwijking > 0.05 &&
      heeftVoorschotIndicatie && somComponenten > 0) {
    const btwRatio = (totaalInclBtwFinal && totaalExclBtwFinal > 0.01)
      ? (totaalInclBtwFinal / totaalExclBtwFinal) : 1.21;
    voorschotCorrectie = {
      gelezen_totaalExclBtw: totaalExclBtwFinal,
      gecorrigeerd_totaalExclBtw: somComponenten,
      voorschottenInclBtw: voorschotIncl || null,
      netto_te_betalen_inclBtw: (parsed.totaalTeBetalenInclBtw !== null && parsed.totaalTeBetalenInclBtw !== undefined)
        ? parseFloat(parsed.totaalTeBetalenInclBtw) : totaalInclBtwFinal,
      reden: 'Gelezen totaal leek het netto te betalen saldo (na aftrek voorschotten); ' +
             'gecorrigeerd naar de bruto totale kost = som van de kost-componenten.'
    };
    totaalExclBtwFinal = somComponenten;
    totaalInclBtwFinal = Math.round(somComponenten * btwRatio * 100) / 100;
    if (!_provider_flags.includes('totaal_gecorrigeerd_voor_voorschotten')) {
      _provider_flags.push('totaal_gecorrigeerd_voor_voorschotten');
    }
    // Sumcheck bijwerken zodat de wizard geen valse AFWIJKING-waarschuwing toont.
    consistentie.status = 'OK_NA_VOORSCHOT_CORRECTIE';
    consistentie.totaal_factuur = totaalExclBtwFinal;
    consistentie.delta_eur = 0;
    consistentie.delta_pct = 0;
    consistentie.opmerking = `Totaal gecorrigeerd naar bruto totale kost (€${somComponenten}) ` +
      `na detectie van aftrek-voorschotten; som componenten klopt nu.`;
  }

  // 2h. v1.4 (sessie 9b): multi-EAN normalisatie + CRM-velden.
  const geldigeRollen = ['afname_elek', 'injectie_elek', 'gas'];
  let eanBlokken = Array.isArray(parsed.eanBlokken) ? parsed.eanBlokken : [];
  eanBlokken = eanBlokken
    .filter(b => b && typeof b === 'object' && b.ean)
    .map(b => ({
      ean: String(b.ean).trim(),
      rol: geldigeRollen.includes(b.rol) ? b.rol : 'afname_elek',
      leveringsadres: b.leveringsadres || parsed.leveringsadres || null,
    }));
  // v1.6.0 (Johan): ALLE EAN'S. (a) EAN's normaliseren (enkel cijfers) + dedup; (b) elke eanNrs-EAN die nog niet in
  //   eanBlokken zit wordt toegevoegd (vroeger enkel als eanBlokken leeg was → een 2e/3e EAN viel weg); (c) deterministische
  //   PDF-tekstscan vult aan wat de AI miste. Rol van aangevulde EAN's is onzeker → _rol_bron ≠ 'ai'.
  const _eanD = (x) => String(x == null ? '' : x).replace(/\D/g, '');
  const _gezien = new Set();
  eanBlokken = eanBlokken.map(b => Object.assign({}, b, { ean: _eanD(b.ean) || b.ean, _rol_bron: 'ai' }))
    .filter(b => { const k = _eanD(b.ean); if (!k || _gezien.has(k)) return false; _gezien.add(k); return true; });
  const _extra = [];
  (Array.isArray(parsed.eanNrs) ? parsed.eanNrs : []).forEach(e => { const k = _eanD(e); if (k.length >= 13 && !_gezien.has(k)) { _gezien.add(k); _extra.push({ ean: k, bron: 'eanNrs' }); } });
  try { _pdfEanScan(files).forEach(k => { if (!_gezien.has(k)) { _gezien.add(k); _extra.push({ ean: k, bron: 'pdf_scan' }); } }); } catch (e) { console.warn('[extract] PDF-EAN-scan faalde (niet-blokkerend):', e.message); }
  _extra.forEach(x => eanBlokken.push({ ean: x.ean, rol: 'afname_elek', leveringsadres: parsed.leveringsadres || null, _rol_bron: x.bron }));
  if (_extra.length) { console.log(`[extract] v1.6: ${_extra.length} extra EAN('s) aangevuld: ${_extra.map(x => x.ean + ' (' + x.bron + ')').join(', ')}`); if (!_provider_flags.includes('ean_aangevuld')) _provider_flags.push('ean_aangevuld'); }
  parsed.eanNrs = eanBlokken.map(b => b.ean);
  const eanAansluitingen = {
    afname: eanBlokken.filter(b => b.rol === 'afname_elek').length,
    injectie: eanBlokken.filter(b => b.rol === 'injectie_elek').length,
    gas: eanBlokken.filter(b => b.rol === 'gas').length,
    zeker_afname: eanBlokken.filter(b => b.rol === 'afname_elek' && b._rol_bron === 'ai').length,
    zeker_injectie: eanBlokken.filter(b => b.rol === 'injectie_elek' && b._rol_bron === 'ai').length,
    totaal_elek: eanBlokken.filter(b => b.rol !== 'gas').length,
  };
  const primaireAfnameEan =
    (eanBlokken.find(b => b.rol === 'afname_elek') || eanBlokken[0] || {}).ean || null;
  const injectieEan = (eanBlokken.find(b => b.rol === 'injectie_elek') || {}).ean || null;
  const gasEan      = (eanBlokken.find(b => b.rol === 'gas') || {}).ean || null;

  const _afnameMwh = (parseFloat(parsed.afnameKwh) || 0) / 1000.0;

  // CRM-velden (Odoo res.partner x_-velden). Enkel FACTUUR-afleidbaar (Groep A +
  // factuurdeel Groep B). Groep C/D (financials, lead-score) komen uit sessie 20/
  // analyse en blijven null. x_jaarverbruik_mwh = periode-volume; de jaarprojectie
  // gebeurt in de wizard/staffel (niet hier).
  const _crmVelden = {
    x_ean_elek_afname:    primaireAfnameEan,
    x_ean_elek_injectie:  injectieEan,
    x_ean_gas:            gasEan,
    x_aansluit_kva:       (typeof aansluitVermogenKva === 'number') ? aansluitVermogenKva : null,
    x_dnb:                dnbFinal || null,
    x_huidig_leverancier: parsed.leverancier || null,
    x_jaarverbruik_mwh:        _afnameMwh || null,
    x_maandpiek_referentie_kw: (bron.maandpiekKw != null ? bron.maandpiekKw
                                : (bron.gekozenMaxKw != null ? bron.gekozenMaxKw : null)),
    x_pv_bestaand_kwp:         (typeof pvKwp === 'number') ? pvKwp : null,
    x_huidig_contract_einddatum: parsed.contractEinddatum || null,
    x_profiel_type:            null,   // gekozen in de wizard
    x_bess_aanwezig:           null,   // niet uit factuur afleidbaar
    x_laadpalen_aanwezig:      null,   // niet uit factuur afleidbaar
    // Extra identiteitsvelden (buiten de 23-lijst, handig voor CRM/attributie):
    x_klantnummer_leverancier: parsed.klantnummerLeverancier || null,
    x_contactpersoon:          parsed.contactpersoon || null,
  };

  // v1.4.7: voorschotfactuur-gate (deterministisch + LLM-vlag). Zie detecteerVoorschot.
  const _voorschot = detecteerVoorschot(parsed);
  if (_voorschot.is_voorschot && !_provider_flags.includes('voorschotfactuur')) _provider_flags.push('voorschotfactuur');

  // Stap 3: response payload
  // v1.5.0 (Johan): METERTYPE-DETECTIE. Een DIGITALE meter draagt capaciteitstarief + gemeten maandpiek/
  //   toegangsvermogen; een ANALOGE (klassieke) meter heeft dat NIET (geen piekmeting, enkel jaarlijkse standen).
  //   Sinds 2023 heeft elke digitale meter in Vlaanderen capaciteitstarief → géén capaciteit + géén maandpiek/toegang
  //   ⇒ hoogstwaarschijnlijk analoog. Gevolg downstream: geen piekmeting, geen relevante Fluvius-kwartierdata → studie
  //   op standaardprofiel geschaald op het verbruik (geen mandaat/kwartierdata-opt-in in de EK-flow).
  // v1.5.1 (Johan-debug LUMINUS): meterType-detectie ROBUUST gemaakt. VALKUIL: een ANALOGE (klassieke) meter betaalt
  //   óók een "Vaste Bijdrage Capaciteit" (bv. Fluvius E292 — een FORFAIT in €/jaar) en distributie op kWh-tarief
  //   (E291 Verbruik) — maar heeft GEEN gemeten maandpiek in kW. Een DIGITALE meter betaalt capaciteitstarief op een
  //   GEMETEN MAANDPIEK (kW). Daarom is enkel een gemeten piek IN kW (maandpiek/capaciteit-kW) een betrouwbaar digitaal
  //   signaal. De capaciteit-in-€ (forfait) én een afgeleid toegangs-/aansluitvermogen NIET: die verschijnen/leiden we
  //   ook op een analoge factuur af, waardoor dezelfde factuur soms vals als 'digitaal' werd herkend (8 kW-default).
  const _maandpiekKw  = parseFloat((bron && bron.maandpiekKw) || 0) || 0;
  const _capaciteitKw = parseFloat((bron && bron.capaciteitKw) || 0) || 0;
  const heeftPiekmeting = (_maandpiekKw > 0) || (_capaciteitKw > 0);   // enkel een GEMETEN piek in kW = digitale kwartiermeter
  // v1.5.2 (Johan 28-11): een VOORSCHOTFACTUUR draagt geen meterstanden, netkosten-detail of piek → daaruit kan je het
  //   metertype NIET afleiden (een 285 MWh-KMO kreeg «Analoge meter gedetecteerd»). Voorschot zonder gemeten piek → 'onbekend'.
  const meterType = heeftPiekmeting ? 'digitaal' : (_voorschot.is_voorschot ? 'onbekend' : 'analoog');

  const baseCase = {
    ...parsed,
    is_voorschot: _voorschot.is_voorschot,
    voorschot_reden: _voorschot.voorschot_reden,
    factuurType,
    meterType,               // v1.5.0: 'digitaal' | 'analoog'; v1.5.2: 'onbekend' bij een voorschotfactuur
    heeftPiekmeting: (heeftPiekmeting || !_voorschot.is_voorschot) ? heeftPiekmeting : null,   // v1.5.0: false = geen gemeten piek; v1.5.2: null = onbekend (voorschot)
    aansluitVermogenKva,
    totaalExclBtw: totaalExclBtwFinal,
    totaalInclBtw: totaalInclBtwFinal,
    _voorschot_correctie: voorschotCorrectie,
    eanBlokken,
    eanAansluitingen,        // v1.6.0: telling per rol (splits-check meerdere aansluitingen)
    _crmVelden,
    spanningsniveau: spanningsniveauFinal,
    dnb: dnbFinal,
    pvKwpAanwezig: pvKwp,
    _aansluitvermogenBron: bron,
    _capaciteitstariefAnalyse: capaciteitAnalyse,
    _dnbLookup: {
      postcode: dnbLookup.postcode,
      dnb_uit_postcode: dnbLookup.dnb,
      dnb_op_factuur: parsed.dnb || null,
      gemeenten: dnbLookup.gemeenten,
      discrepancy: dnbDiscrepancy,
      tariefKey_gebruikt: dnbTariefKey
    },
    _consistentie: consistentie,
    // v1.4.4: rekencontrole op de factuurregels — de frontend kan hiermee de regels
    // tonen ter verificatie en exact aanwijzen wélke regel niet opgaat.
    _regelcontrole: regels,
    _factuurRegels: Array.isArray(parsed._factuurRegels) ? parsed._factuurRegels : [],
    _factuur_leeftijd: leeftijd,
    _tariefjaar_match: {
      ...tariefjaarMatch,
      tarieven_referentiejaar: TARIEVEN_REFERENTIEJAAR
    },
    _provider_flags,
    _uncertain
  };

  return {
    ok: true,
    baseCase,
    _meta: {
      model: usedModel,
      duration_ms: Date.now() - t0,
      input_tokens: aiResult.usage.input_tokens,
      output_tokens: aiResult.usage.output_tokens,
      n_files: files.length,
      version: '1.6.3'
    }
  };
}

module.exports = { run, kiesActueelModel, DNB_TO_TARIEF_KEY, detecteerVoorschot, _lijnSommen, _pdfEanScan, _gs1Ok };
