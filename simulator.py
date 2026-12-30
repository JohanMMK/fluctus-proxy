#!/usr/bin/env python3
# ============================================================================
# FLUCTUS BATTERY DISPATCH SIMULATOR
# Versie:        v1.35.0 (2026-12-30, Johan, Spar): LADEN BINNEN HET TOEGANGSVERMOGEN — een betalend/kadeplein met 'net_begrensd' (EK ≥ 0.438.12)
#                laadt grid-first onder het toegangsvermogen, de rest uit de batterij (≤ batterij-kW, met de laadtoestand); is de batterij
#                (bijna) leeg, dan laadt de paal trager (gemist). Dat tekort verhoogt de aansluiting NIET (ook niet met bezoekers_leveren).
#                Met 'net_kva' (> toegangsvermogen, EK: vinkje uit + manuele kVA): de aansluiting wordt vast op die waarde gezet
#                (verzwaring = net_kva − toegangsvermogen) en de paal toptaf op die waarde, de rest uit de batterij.
#                Zonder het veld: identiek aan v1.34.0.
# Versie (vorig): v1.34.0 (2026-12-30, Johan, Spar Zilverberg): DC-LADER OP DE BATTERIJ (DC-gekoppeld achter de hybride omvormer) —
#                een betalend/kadeplein met 'dc_koppel' (EK ≥ 0.434.0) laadt van de DC-bus: de batterij levert rechtstreeks (tot 0,5 C,
#                niet begrensd door het AC-vermogen van de hybride), het net enkel via de hybride (≤ batterij-kW = omvormer-kVA).
#                Die laadvraag zit NIET in het verbruik (geen netpiek), maar als vaste DC-last op de laadtoestand in de LP
#                (maand-arbitrage, maand-onbalans, stacked), met een zware tekort-slack. Geen automatische verhoging van de aansluiting
#                voor een DC-gekoppeld plein. Zonder batterij of zonder het veld: identiek aan v1.33.0.
# Versie (vorig): v1.33.0 (2026-12-16, Johan): STROMEN — inp['emit_stromen'] voegt pv_kw, verbruik_kw en gebouw_kw per kwartier toe aan de
#                profielen (kruis/ster en donuts in het klantrapport, het A4 en het Energie-Bezoek). Zonder het veld: identiek.
# Versie:        v1.32.0 (2026-12-11, Johan, Vandenhende): TIJDSAFHANKELIJK NETTARIEF (Wallonië LS ≤ 56 kVA, tarief IMPACT /
#                bihoraire) — een tariefkaart met 'tou_uur_eur_mwh' (24 waarden, €/MWh per uur van de dag, alle dagen) vervangt
#                'proportioneel_eur_mwh': de LP-objective krijgt per kwartier het uurtarief (contract['_lp_tou'], per horizon),
#                de jaarfactuur rekent groep B proportioneel per kwartier op het uur van de timestamp. Zonder het veld: identiek.
# Versie:        v1.31.0 (2026-12-10, Johan, Vangheluwe): BETALEND PLEIN — 'gelijktijdig_max' (EK ≥ 0.272.0) begrenst de gelijktijdige
#                sessies van een bezoekers-/kadeplein (de reservepaal laadt nooit tegelijk op vol vermogen); zonder veld = aantal_palen.
# Versie:        v1.30.0 (2026-11-26, Johan): BTW PARTICULIER — inp['btw_klant_pct'] (server 15.474.0, enkel particulier vanuit EK):
#                de jaarfactuur rekent de afnameposten × (1 + pct/100), injectie-energie en energiefonds btw-vrij; subtotaal_excl_btw
#                = klantkost incl. btw, subtotaal_zonder_btw = excl. De sturing (LP) rekent nog excl. btw. Zonder het veld: identiek.
# Versie:        v1.29.0 (2026-11-25, Johan): INJECTIEGRENS VAN DE CABINE — max_injectie_kw_hard (server 15.473.0: min(omvormers +
#                batterij, cabine_kva)) geldt nu ook in de passieve dispatch (geen sturing / zelfconsumptie zonder sturing): het
#                overschot boven de grens telt als afgeremde PV. De maand-arbitrage-LP mag afremmen zodra het PV-overschot de grens
#                overschrijdt (anders Infeasible). Zonder opgegeven cabine: ongewijzigd.
#                v1.28.0 (2026-11-19, Johan): KADE UIT DE DC-LAADBUFFER — met een DC-buffer en slim laden levert de buffer aan de lader
#                eerst aan de kade-sessies (snelladen tijdens laden/lossen; buffervermogen + SOC), dan de vrije aansluiting, dan de
#                AC-batterij. Om de SOC chronologisch te laten kloppen loopt dit geval dag per dag over alle pleinen (binnen de dag
#                op het begin van het venster: kade overdag vóór de nachtsessie), met bijladen na de dag en op rustdagen (weekend).
#                Zonder kade of zonder buffer: exact het vorige pad (regressietest identiek). Transport Schreurs: v1.27.0 gaf 673 kW.
# Versie (vorig): v1.27.0 (2026-11-19, Johan): PLEIN TYPE 'KADE' — snelladen tijdens laden/lossen van de eigen vloot. Zelfde
#                sessiemodel als 'bezoekers' (_bezoekers_demand: vaste duur aan paal_kw, aantal_palen, vensters, wachtrij),
#                maar modus 'kade': de aansluiting stijgt bij tekort (telt niet als bezoekersplein), server telt het als eigen vloot.
# Versie:        v1.26.0 (2026-11-03, Johan): (1) MAXIMUMTARIEF IN DE STURING — bindt de VREG-grens in een maand al passief, dan stuurt de
#                LP met de echte marginale kost (afname = maximumtarief/MWh, maandpiek-prikkel 0); de batterij drijft de netkost niet meer op.
#                (2) TOEGANGSVERMOGEN ALS KEUZE (opt-in inp.tv_optimaliseer): laagste contract dat de batterij haalt (+ marge 1 − piek_realisatie),
#                arbitrage daarbinnen, terug verhogen zolang arbitrage meer oplevert dan het toegangsvermogen kost → output.toegangsvermogen_opt.
# Versie (vorig): v1.25.0 (2026-10-30, Johan): LAADPLEIN-BATTERIJ MET DOORLOPENDE LAADTOESTAND. _bouw_ev_load gaf de batterij elke
#                dag opnieuw haar volle bruikbare energie (dagbudget), zonder te toetsen of ze de dag ervoor wel kon bijladen.
#                Gevolg (Sambreville, 8 kW + 10 MWh): de laadvraag paste «elke dag», geen tekort → geen verhoging van de
#                aansluiting, terwijl 8 kW + winterzon de batterij nooit kunnen vullen (energiebalans sloot niet, ± 350 MWh).
#                Nu: dagbudget = laadtoestand die doorloopt (start vol), − wat de sessies uit de batterij halen, + wat de vrije
#                aansluiting + PV-overschot de dag ervoor kunnen bijladen (begrensd door batterijvermogen en -energie, η 0,95
#                per richting). Vaste-punt-iteratie (max 6) tot de budgetten kloppen. Tekort → de bestaande verhoging van de
#                aansluiting (wagenpark / bezoekers_leveren) of gemiste sessies. Zonder batterij-energie: ongewijzigd.
# Versie (vorig): v1.24.0 (2026-10-30, Johan): emit_edu → profielen + onbalansprijs, benutte/afgezette PV en verbruik per kwartier (markt-edu).
# Versie (vorig): v1.23.1 (2026-10-29, Johan): DC-laadbuffer (inp.dc_buffer {kw,kwh}) met doorlopende SOC — levert eerst aan de voertuigen,
#                laadt daarna (en op rustdagen) bij uit de vrije aansluiting op de goedkoopste kwartieren; AC-batterij ongewijzigd.
# Versie (vorig): v1.22.1 (2026-10-28, Johan): leveranciersfee injectie zonder nominatie (forfaitair) niet meer dubbel — enkel de
#                onbalans-afslag (S1: 11 i.p.v. 15 + 11 €/MWh); ook de drempel voor PV afzetten volgt die ene fee.
# Versie:        v1.22.0 (2026-10-28, Johan): VERGELIJKING MET VOLTMASTERS (8 KMO-dossiers) — drie expliciete keuzes:
#                (1) pv_curtailment.trigger_netto: PV-overschot wordt (zonder LP-batterij) afgezet zodra de NETTO injectiewaarde
#                    negatief is: spot < leveranciersfee injectie (markdown_dam, of markdown_imb in forfaitair) + injectie-nettarief,
#                    i.p.v. enkel spot < 0.
#                (2) batterij.cyclus_kost_eur_mwh: expliciete degradatiekost in de dispatch (overschrijft capex/(cycli×DoD×kWh)).
#                    EK-modus «voorzichtig» = capex-gebaseerd (± € 48,6/MWh ontladen); «volledig» = 0 (zoals Voltmasters).
#                (3) contract.markdown_dam_override: leveranciersfee injectie per dossier (factuur) i.p.v. de staffel.
#                Zonder deze velden: identiek aan v1.21.1.
# Versie:        v1.21.1 (2026-10-28, Johan): met gestuurde batterij duwt de gelijktijdige afname/injectie (v1.18.0) de gefactureerde
#                afname nooit boven max(fysieke afname, max_afname_kw_hard) — het EMS bewaakt de aansluiting (Deca: fictieve 1.702 kW).
# Versie:        v1.21.0 (2026-10-27, Johan): PIEK-REALISATIE BEGRENSD OP DE AANSLUITING — de 75 %-regel (voorspelfouten) werkt enkel
#                onder de harde aansluitingsgrens; de gefactureerde maandpiek komt nooit boven max(LP-piek, max_afname_kw_hard).
# Versie:        v1.20.1 (2026-10-27, Johan): jaarfactuur geeft ook maandpieken_afname_lp_kw door (fysieke LP-pieken vóór de piek-realisatie) — server gebruikt die voor de verzwaring-toets.
# Versie:        v1.20.0 (2026-10-27, Johan): MAXIMUMTARIEF (VREG-tarieflijst 2026). bereken_jaarfactuur begrenst per maand de
#                netkost toegangsvermogen + maandpiek + kWh-tarief + ODV + toeslagen op maximumtarief_eur_mwh × afname (MWh).
#                Overschrijding, reactief en databeheer vallen erbuiten. Korting = B['maximumtarief'] (negatief) + B['_maximumtarief'].
#                Bindend bij lage benuttingsgraad (zomermaanden met PV); geen waarde in de kaart → geen begrenzing.
# Versie:        v1.19.0 (2026-10-24, Johan): ZELFCONSUMPTIE ZONDER STURING — inp['zelfconsumptie_dom'] (met geen_arbitrage + batterij):
#                batterij laadt enkel met PV-overschot (ook bestaande PV uit het injectieprofiel) en ontlaadt bij afname (geen
#                prijs, geen netladen). Enkel gebruikt door het klantrapport-scenario «zonder spotsturing». Zonder vlag: ongewijzigd (idle).
# Versie:        v1.18.0 (2026-10-23, Johan): GELIJKTIJDIGE AFNAME + INJECTIE BINNEN HETZELFDE KWARTIER. Een digitale meter
#                registreert per kwartier afname ÉN injectie apart (schommelingen binnen het kwartier). Het kwartiermodel ziet
#                enkel het netto saldo → bij gemeten afname- + injectieprofielen lagen beide volumes te laag (bv. 187/218 i.p.v.
#                gemeten 217/248 MWh). Nieuw: inp['gelijktijdig'] = {profiel_kwartier (35040, som=1), jaarvolume_mwh} = Σ min(afname,
#                injectie) per kwartier (server). Dat volume telt in de FACTUUR bij afname én injectie in elk scenario (ook met
#                batterij: conservatief — de besparing wijzigt niet, de factuur van vandaag klopt met de meting). LP ongewijzigd.
#                KPI gelijktijdig_mwh.
# Versie:        v1.17.0 (2026-10-13, Johan): BETALEND PLEIN LEVERT DE GEVRAAGDE KM. (1) paal_kw van de rij wint van het
#                paaltype-default (11 kW opgegeven = 11 kW per wagen; vroeger AC22 → 22 kW, dubbele energie). (2) Plein-vlag
#                'wachtrij': is er geen paal vrij, dan wacht de sessie tot er één vrijkomt (zelfde dag) i.p.v. te vervallen.
#                (3) Nachtvenster (start > eind, bv. 19→7 u) wordt gesplitst in 19–24 + 0–7 (sessies pro rata de uren).
#                (4) inp['bezoekers_leveren'] (EK): ook met een betalend plein verhoogt de sim het toegangsvermogen tot alles
#                geleverd is (gebouw + laadplein op dezelfde aansluiting). Zonder vlag: ongewijzigd (nooit verhogen).
#                Generator-pleinen (paaltype GEN) blijven buiten de verhoging.
# Versie:        v1.16.0 (2026-10-12, Johan): VOLLEDIGE AFNAMEKOST IN DE STURING + AFREMMEN IN DE LP. (1) De LP-objective
#                kende per MWh afname enkel spot + marge + GSC/WKK/vergroening; het proportionele nettarief, transport-
#                kWh, ODV/toeslagen/saldi en de accijns (marginale schijf) zaten enkel in de factuur. Daardoor zag de LP
#                laden van het net bij ±0 €/MWh als gratis (Solidaris: +13 MWh afname met batterij) en verkoos ze dat
#                boven zonnestroom opslaan. Nu: contract['_lp_vol_afn'] / ['_lp_vol_inj'] (€/MWh, uit de netbeheer-
#                tarieven, gezet in run_simulation) tellen mee in ALLE LP's. (2) Met batterij wordt PV niet meer vóór de
#                LP afgekapt (pv_curtailment 'cap_op_verbruik'): de maand-arbitrage-LP krijgt een pv_curt-variabele en
#                kiest zelf tussen opslaan, verbruiken, injecteren of afremmen. Afgeremde PV (LP, ook BSP) wordt na de
#                factuur van pv_kw afgetrokken en telt in kpi.pv_curtailed_mwh. Zonder batterij: ongewijzigd.
# Versie:        v1.15.0 (2026-10-12, Johan): REALISTISCHE PIEKAFVLAKKING. De LP kent de toekomst perfect en shaaft de
#                maandpiek dus maximaal (bv. 153 → 77 kW). Een echte EMS werkt met een voorspelde netlimiet en haalt
#                dat niet volledig. Nieuw (opt-in via inp['piek_realisatie'] = f, 0 ≤ f < 1, enkel met batterij): de
#                GEFACTUREERDE maandpiek = ref − f × (ref − LP-piek), met ref = de passieve piek zonder batterij
#                (verbruik − PV). Ligt de LP-piek boven ref → ongewijzigd. Dispatch/LP ongewijzigd; enkel de
#                facturatie (capaciteit + jaarpiek-output). Zonder parameter → identiek aan v1.14.5.
# Versie:        v1.14.5 (2026-09-30, Johan): MAAND-ENERGIEBALANS. kpi.maand_energiebalans = per kalendermaand
#                (jan..dec) de PV-bestemming in MWh — pv_direct_mwh / pv_via_batt_mwh / pv_injectie_mwh — uit
#                dezelfde per-kwartier-routing die de jaartotalen levert. Voedt de nieuwe energiebalans-bijlage
#                in het klantrapport (staafdiagram: positief zelfconsumptie PV direct + via batterij, negatief
#                injectie) + de donuts (zelfconsumptie/zelfvoorziening). Geen gedragswijziging aan de dispatch.
# Versie:        v1.14.4 (2026-09-30, Johan): ONBALANS ENKEL OP FYSIEKE FLEX. De factuur-nominatie voor de
#                onbalans-variant is nu de PASSIEVE fysieke positie (verbruik − PV) i.p.v. de LP-paper-nominatie
#                (nom_eff = forecast + spec_dev/paper-capture). Gevolg: de deviation die aan de imbalanceprijs
#                wordt afgerekend is precies de FYSIEKE flex — batterij-doorzet + PV-curtailment/injectie-modulatie
#                — en NOOIT de fabriekslast. Zonder batterij/curtail is grid_in ≈ verbruik − PV ⇒ dev ≈ 0 ⇒
#                onbalans ≈ €0 (bv. PV-only Gerresheimer, injectie ~1,4 MWh). De LP-dispatch (fysieke stromen,
#                batterij tegen IMB) blijft ongewijzigd; enkel de settlement-basis verandert. Maakt paper_capture_
#                rate/forecast_modus grotendeels irrelevant voor de onbalans-boeking. Spot-besparing ONGEWIJZIGD.
# Versie:        v1.14.3 (2026-09-30, Johan): ONBALANS NOODVAL-COLLAPSE FIX (RCA). De nominatie-bovengrens in
#                lp_dispatch_month_bsp stond op max_afname_hard. Zodra de fysieke lastpiek boven de aansluiting
#                uitkwam (forecast_afn > contract, bv. Gerresheimer 10.765 kW > 9.200 kW) kon nom_afn de forecast
#                niet halen → de per-dag paper-budget-constraint (1,8%) werd INFEASIBLE → élke maand viel op de
#                noodval (grid_in=0) → de VOLLEDIGE afname verdween uit de factuur → absurde onbalans-"besparing".
#                Live diagnose: lp_diagnostics optimal_dagen=0, alle 365 dagen 'verloren'. Fix: nom-bovengrens =
#                max(fysieke cap, forecast-piek) → spec_dev=0 altijd haalbaar → geen noodval; de 1,8%-budget-
#                constraint houdt de paper-afwijking klein (geen runaway). Regressie-vrij voor piek<cap (byte-
#                identiek). Spot-besparing (variant 'sturing', maand-arb-LP) ONGEWIJZIGD.
# Versie:        v1.14.2 (2026-09-30, Johan): ONBALANS-CAPTURE BEGRENSD IN DE MAAND-BSP-RETRY. De retry-ladder van
#                lp_dispatch_month_bsp verwijderde bij niveau 2 het spec-budget (multiplier=-1) en gebruikte ×10 in de
#                feasibility-terugval → de LP zette nom_afn≈0 en rekende de VOLLEDIGE afname aan de imbalanceprijs af
#                → absurde onbalans-"besparing" (bv. €13,9M op een 67 GWh PV-only dossier; €110k op Microtherm). Fix:
#                het spec-budget (paper-capture, gekalibreerd 1,8%) wordt NOOIT meer losgelaten; feasibility wordt
#                uitsluitend opgelost via de ZACHTE fysieke caps (feasibility_only, big-M grid_in/out). Zo blijft de
#                onbalans-boeking altijd begrensd tot de realistisch oogstbare flex (batterij-doorzet + PV-curtail/
#                injectie). Spot-besparing (variant 'sturing', maand-arb-LP) ONGEWIJZIGD — enkel de onbalans-variant.
# Versie:        v1.14.1 (2026-08-20 Europe/Brussels, Johan): BEZOEKERS — 'aantal_palen' begrenst de gelijktijdige
#                sessies (fysieke palen); piek-vraag plein = aantal_palen × paal_kw, overvraag = gemist.
# Versie:        v1.14.0 (2026-08-20 17:36 Europe/Brussels, Johan): NIEUW LAADPLEIN-TYPE 'betalende bezoekers'.
#                Random sessies in 1..n vensters, elk een vaste duur aan het paalvermogen (AC22/DC160). De vraag
#                wordt bediend uit de vrije aansluitruimte + batterij (grid-first), aansluiting NOOIT verzwaard →
#                wat niet past = gemist (throttling). _bezoekers_demand() genereert het per-kwartier profiel;
#                _laadplein_prep herkent type_plein='bezoekers'; _bouw_ev_load serveert het chronologisch;
#                run_simulation slaat de auto-verzwaring over bij een bezoekersplein. Plein-output: modus+gemist.
# Versie:        v1.13.2 (2026-08-17 15:52 Europe/Brussels, Johan): THUISLADEN factuurdetail — _tl_detail geeft nu
#                A_certificaten (GSC+WKK) apart terug (deelverzameling van A_energie), zodat de app de
#                certificaten als eigen lijn kan tonen. A_energie zelf blijft het volledige groep-A-subtotaal.
# Versie:        v1.13.1 (2026-08-17 14:09 Europe/Brussels, Johan): THUISLADEN factuurdetail-FIX. _tl_grp_sum telde het
#                reeds-berekende '_subtotaal'-veld van elke groep MEE bovenop de componenten → factuurgroepen ~2× te hoog
#                (kloppen niet met het totaal). Gebruikt nu '_subtotaal' (of enkel de niet-onderstreepte componenten).
# Versie:        v1.13.0 (2026-08-17 11:58 Europe/Brussels, Johan): THUISLADEN omvormer-sizing via C-rate. _tl_batt_pick
#                kiest nu de omvormer die NET GROTER is dan kWh/C-rate (C=2 default) i.p.v. altijd de goedkoopste (5 kVA).
#                Grotere batterij → grotere omvormer → shaaft ook een hógere piek. Zo variëren piek/laadfactor met batterijmaat.
# Versie:        v1.12.1 (2026-08-17 11:25 Europe/Brussels, Johan): THUISLADEN single-cell modus (_tl_cell) →
#                server.js kan de 30 ankers parallel spawnen. Context/cel-logica in _tl_build_context/_tl_cell_compute
#                (gedeeld door de parallelle én de sequentiële fallback-lus). Geen gedragswijziging in de cijfers.
# Versie:        v1.12.0 (2026-08-17 11:11 Europe/Brussels, Johan): THUISLADEN — run_thuisladen splitst nu per wagen
#                een WEEKDAG-sessie (5 dagen, venster wd) en WEEKEND-sessie (2 dagen, venster we); jaar-km 5/7·2/7.
#                Per anker ook max-piek (jaarpiek_afname_kw) + factuurgroepen A–E + energieflows (PV/net, via batterij).
# Versie:        v1.11.3 (2026-08-16, Johan): ONBALANS-PAD (lp_dispatch_month_bsp) krijgt dezelfde EV-tekort-slack
#                als het arbitrage-pad. Onder VERZADIGING (EV-laadvraag > transfo+batterij) viel de maand-BSP-LP
#                terug op 'niveau 4: maand verloren' → grid_in=0 → ALLE volumetrische factuurposten (energie,
#                distributie-volume, Gsc/Wkk/vergroening/accijnzen/heffingen) stortten in richting €0. Zo werd de
#                'met onbalans'-kolom absurd laag (LIP3: €9,5/MWh; LIP2: gehalveerd) terwijl 'zonder onbalans'
#                stabiel bleef. Fix: nieuwe param ev_load_kw + ev_tekort-slack in de balans (grid_in - grid_out +
#                p_dis - p_ch + (pv-curt) + ev_tekort == consumption), straf 1000 EUR/MWh → het niet-passende
#                EV-deel valt weg als tekort i.p.v. de maand te laten instorten. Caller geeft de grid-first gekapte
#                _ev_load[i0:i1] door. Zo blijven de drie sturingen op DEZELFDE leverbare last (appels-met-appels),
#                de transfo hard begrensd, en de onbalans-meerwaarde realistisch. Zonder ev_load_kw (IMBY/ijk) = no-op.
#                Getest (unit-harness): verzadigd 900 kW → vóór retry4/afname 0/gsc €0; ná retry2/afname 272,5 MWh/
#                gsc €2.997/ev_tekort 26,6 MWh. Niet-verzadigd 500 kW → ongewijzigd (retry0, identiek).
# Versie:        v1.11.2 (2026-08-16, Johan): LAADLADDER met HARDE transfo-limiet. De EV-laadvraag wordt nooit
#                over de aansluiting (bv. 635 kW) geduwd; de veiligheden zijn fysiek. Ladder: (1) grid-first —
#                _bouw_ev_load(grid_first=True) laadt eerst met grid ONDER de transfo, batterij enkel als
#                bijvulling voor de rest; (2) fallback: wat niet past → tekort (echt km-tekort i.p.v. clip);
#                (3) lp_dispatch_month_arb kreeg ev_tekort-slack (param ev_load_kw): het EV-deel mag als laatste
#                redmiddel wegvallen tegen 1000 EUR/MWh straf i.p.v. de maand-LP INFEASIBLE te maken (was de
#                oorzaak van 'verloren dagen' / garbage-cijfers). Zo blijft de transfo hard begrensd, springt de
#                batterij bij, en gaat vrije batterij-ruimte spot/onbalans verdienen. ENKEL energy arbitrage +
#                imbalance settlement. Actief bij Simuleer (geen_aansluiting_verhoging=True).
# Versie:        v1.11.1 (2026-08-16, Johan): FLOOR p_charge/p_discharge op >=0 bij LP-extractie. Bij een
#                INFEASIBLE maand-LP (EV-laadvraag > aansluiting+batterij) gaf CBC garbage variabele-waarden
#                buiten de bounds (grote NEGATIEVE p_ch/p_dis) terug; de clip kapte enkel de bovengrens. Die
#                negatieve p_ch vervuilden de PV-energiebalans-routing (negatieve 'naar de batterij', injectie >
#                gebruikte PV) en de cycli. max(0.0, .) is no-op bij optimale solves. ENKEL weergave/balans + cycli.
# Versie:        v1.11.0 (base 'sturing' arbitrage-case piek-bewust: nieuwe lp_dispatch_month_arb draait
#                spot-arbitrage + PIEKSHAVING + zelfconsumptie op kalendermaand-niveau. De maandpiek-term
#                (maandpiek_B/12 + transport_maandpiek_D) verhuist piekshaving van de onbalans-windfall (B)
#                naar de gegarandeerde base case (A). Vervangt per-dag stacked voor de base case; vlag
#                piekshaving_arbitrage (default aan) valt terug op legacy stacked. ENKEL energy arbitrage +
#                imbalance settlement — geen ander verdienmodel.)
# Wijziging v1.11.0 vs v1.10.3: (1) nieuwe functie lp_dispatch_month_arb — maand-scope spot-arbitrage-LP
#   met één monthly_peak-variabele + c_per_maand_kw-kost (identieke tarief-basis als lp_dispatch_month_bsp),
#   SoC cascadeert per maand, GEEN nominatie/deviation/onbalans-machinerie. (2) Dispatch-routing: de base
#   sturing (niet-BSP, niet-geen_arbitrage, batterij aanwezig) gaat nu per kalendermaand via deze functie
#   i.p.v. per-dag lp_dispatch_day_stacked. Zelfconsumptie zat al inherent in de power-balance; piekshaving
#   is nieuw in de base case. onbalans-pad (lp_dispatch_month_bsp) ONGEWIJZIGD.
# Versie:        v1.10.3 (bestaande PV in de LP-run: aanvullingen['pv_zelfverbruik'] telt de netto-afname
#                gross-up terug op de zonvorm — bruto-demand + totale PV in de dispatch, facturatie neutraal)
# Wijziging v1.10.3 vs v1.10.2: build_consumption_profile ondersteunt een derde aanvulling 'pv_zelfverbruik'
#   ({profiel_kwartier: solar_norm, jaarvolume_mwh: bestaande_zelfconsumptie}). Inert wanneer afwezig; oude
#   flow blijft 1-op-1. Server.js v15.43 zet pv.kwp = nieuw + bestaand en levert deze aanvulling aan.
# Versie:        v1.10.2 (PV-zelfverbruik gesplitst gebouw vs laadpleinen + rapport-aliassen)
# Wijziging v1.10.2 vs v1.10.1: het directe PV-zelfverbruik wordt per kwartier gesplitst over gebouw en
#   laadpleinen naar rato van de last (pv_naar_gebouw_mwh + pv_naar_laadplein_mwh = pv_direct). Plus
#   aliassen die het financieel rapport (_frEnergie) verwacht: pv_naar_eigen_verbruik_mwh,
#   pv_via_batterij_mwh, energie_ontladen_mwh. Gebouwlast wordt vastgelegd vóór de EV-merge.
# Versie:        v1.10.1 (correcte batterij-bewuste PV-energiebalans + heldere injectie-opbrengst)
# Wijziging v1.10.1 vs v1.9.2: nieuwe KPI-velden voor de PV-stromen (één geheel, geen gebouw/LP-split).
#   Per kwartier wordt de PV gerouteerd: eerst naar de last (direct), overschot naar de batterij
#   (begrensd op het laadvermogen p_ch), rest naar het net. Zo geldt EXACT:
#     pv_direct_zelfverbruik_mwh + pv_naar_batterij_mwh + pv_injectie_mwh = Σ pv_kw (benut),
#     en + pv_curtailed_mwh = bruto productie. (De eerdere residu-aanpak somde > 100% en zette
#     'via batterij' op 0 — nu opgelost.) Plus injectie_opbrengst_eur (netto), injectie_energie_
#     opbrengst_eur en injectie_netkost_eur uit bereken_jaarfactuur (groep A spot/markdown/imbalance
#     op injectie, groep C injectie-netkosten). Curtailment (pv_curtailed_mwh / vermeden_injectie_
#     kost_eur) bestond al. NB: omvormer-flex-onbalansinkomsten zijn (nog) NIET gemodelleerd.
# Versie:        v1.9.2 (opstelling 2 gedimensioneerd op MINIMALE ENERGIE i.p.v. 2-uurs-piekregel)
# Wijziging v1.9.2 vs v1.9.1: _laadplein_capaciteit dimensioneert opstelling 2 nu als het kleinste
#   aantal standaard 2u-eenheden (120 kW/260 kWh) dat op de bestaande aansluiting 100% van de km
#   levert met gespreid, energie-begrensd (spot-slim) laden — i.p.v. de 2-uurs-batterij op piekvermogen.
#   Zo valt opstelling 2 samen met het groeipad en met de goedkoopste-km/beste-NPV-filosofie.
# Versie:        v1.9.3 (batterij-profielen soc_kwh/batt_ontladen_kw/batt_laden_kw ENKEL bij inp['emit_batt_profielen'])
# Wijziging v1.9.3 vs v1.9.2: de drie batterij-arrays worden alleen nog geëmit als de aanroeper emit_batt_profielen
#   zet (het klantrapport /api/energiekompas/bedrijf-rapport). Standaard weg → /api/opstelling geeft de VOLLE
#   sim-resultaten van 3 varianten terug, dus die verdubbelde 'profielen'-payload deed de opstelling-sweep vastlopen
#   ("Load failed", vooral zonder batterij = grotere zoekruimte). REGRESSIE-FIX.
# Versie:        v1.9.2 (batterij-profielen in output.profielen: soc_kwh, batt_ontladen_kw, batt_laden_kw)
# Wijziging v1.9.2 vs v1.9.1: output.profielen krijgt drie extra per-kwartier arrays (soc_kwh uit soc_all,
#   batt_ontladen_kw uit p_dis_all, batt_laden_kw uit p_ch_all) t.b.v. de klantrapport-heatmaps (SOC / ontladen /
#   laden) en het cycli-kengetal. Additief; leeg als de arraylengte < N (geen batterij / edge-case). De bestaande
#   velden (vermogen_aansluiting_kw, spot_prijs_eur_mwh, kost_eur_mwh) blijven ongewijzigd.
# Versie:        v1.9.1 (energie-begrensde batterij-headroom in _bouw_ev_load)
# Wijziging v1.9.1 vs v1.9.0: _bouw_ev_load begrenst de batterij-bijdrage aan de EV-headroom nu door
#   haar bruikbare energie per laadsessie (nieuwe param battery_kwh = kWh × DoD) i.p.v. haar vermogen
#   onbeperkt te tellen. De ACTUELE dispatch (variant 2/3, incl. de aansluiting-verhoog-zoektocht)
#   geeft die energie mee → een te kleine batterij levert nu écht minder km (tekort > 0) i.p.v. 100%.
#   De dimensioneringszoektocht (_laadplein_capaciteit) laat battery_kwh=None → ongebonden, ongewijzigd.
# Versie:        v1.9.0 (per-laadplein kwartier-arrays voor het laadplein-hoofdstuk)
# Wijziging v1.9.0 vs v1.8.11: _bouw_ev_load kan via de optionele out-parameter
#   per_plein_out per laadplein bijhouden wat er effectief geladen werd (kW/kwartier)
#   en hoeveel er tekortkwam. output.laadplein.pleinen[] bevat nu per plein: naam,
#   aantal, cap_kw, gevraagd_mwh, geladen_mwh, tekort_mwh, piek_kw en load_kw[].
#   Voedt het laadplein-hoofdstuk in het financieel rapport (overzicht + heatmap per
#   plein). Bewust een out-parameter: _bouw_ev_load wordt op zes plaatsen aangeroepen
#   (o.a. in de binaire dimensioneringszoektocht); zonder per_plein_out is het gedrag
#   exact identiek aan v1.8.11.
# Versie:        v1.8.11 (per-kwartier-profielen in output voor financieel rapport)
# Wijziging v1.8.11 vs v1.8.10: output.profielen met per-kwartier arrays
#   (vermogen_aansluiting_kw, spot_prijs_eur_mwh, kost_eur_mwh) t.b.v. de heatmaps.
# Versie:        v1.8.11 (vlag geen_aansluiting_verhoging: aansluiting vast houden i.p.v. verhogen)
# Wijziging v1.8.11 vs v1.8.10: als input 'geen_aansluiting_verhoging' true is (groeipad), wordt de
#   auto-verhoging van het toegangsvermogen overgeslagen — de dispatch clipt op de vaste aansluiting en
#   rapporteert het reële tekort (geladen_mwh = wat er past). Default false → ongewijzigd gedrag.
# Versie:        v1.8.10 (2-uurs batterij-dimensionering + auto-verhoging aansluiting)
# Wijziging v1.8.10 vs v1.8.9: (1) batterij gedimensioneerd als STANDAARD 2-uurs
#   component: kW = max(dagenergie/2, minimaal-vermogen), kWh = 2×kW. (2) Als de
#   MANUEEL gekozen batterij het laadplein niet aankan (variant 2/3), wordt het
#   toegangsvermogen automatisch verhoogd tot het haalbaar is i.p.v. dagen te
#   verliezen; de verhoging staat in output.laadplein.toegangsvermogen_verhoogd_kw.
# Versie:        v1.8.9 (overnacht/wrap-around-laadvensters)
# Wijziging v1.8.9 vs v1.8.8: laadvensters die middernacht overschrijden (v_eind
#   <= v_start, bv. 18→8u) worden nu correct ondersteund i.p.v. afgekapt. De
#   laadsessie loopt van v_start op dag D tot v_eind op dag D+1 (avonddeel +
#   ochtenddeel). Belangrijk voor depots die 's nachts laden — de nodige batterij
#   of aansluitingsverhoging valt dan fors kleiner uit.
# Versie:        v1.8.8 (batterij-dimensionering op slim laden, variant 2)
# Wijziging v1.8.8 vs v1.8.7: _laadplein_capaciteit dimensioneert de geadviseerde
#   batterij (kW + kWh) nu op SLIM laden (shift_spot = variant 2) i.p.v. op dom
#   laden (onmiddellijk). Zo matcht de batterij hoe hij in de standaardsturing
#   echt draait en vermijden we een dimensioneer-mismatch.
# Versie:        v1.8.7 (bug-fix: BSP-nominatie begrensd op fysieke aansluiting)
# Wijziging v1.8.7 vs v1.8.6: KRITIEKE FIX. In de feasibility-terugval kreeg de
#   DAM-nominatie (nom_afn/nom_inj) de big-M (1e9) mee én werd het spec_budget
#   verwijderd → de BSP-papierhandel werd onbegrensd en produceerde absurde
#   facturen (miljarden €) voor sturing 3 (onbalans). Nu: nominatie ALTIJD
#   begrensd op de fysieke aansluiting (max_afname/injectie_hard), en de
#   feasibility-solve houdt een ruim spec_budget aan i.p.v. het te verwijderen.
# Versie:        v1.8.6 (maandpiek op volle gerealiseerde piek bij overschrijding)
# Wijziging v1.8.6 vs v1.8.5: de MAANDPIEK (capaciteitstarief) wordt op de
#   VOLLEDIGE gerealiseerde piek gerekend (niet gecapt op contract) → een
#   overschrijding tilt de maandpiek mee omhoog. Toegangsvermogen + beschikbaar
#   vermogen blijven op het GECONTRACTEERDE niveau (sunk); een klant die NIET
#   verhoogt betaalt de overschrijdingspenalty (geen dubbeltelling met het
#   toegangsvermogen-tarief). Verhoogt de klant wél (verhogen-opstelling), dan is
#   het contract = het verhoogde niveau → die term draagt dan de verhogingskost
#   (verhoging × toegangsvermogen + maandpiek). Onder contract blijft alles sunk.
# Versie:        v1.8.5 (variant 1 ongestuurd = mag boven toegangsvermogen)
# Wijziging v1.8.5 vs v1.8.4: variant 1 (geen sturing) laadt de EV ONMIDDELLIJK
#   en ongetemperd door het toegangsvermogen, met batterij idle en zuiver
#   passieve dispatch → de totale afname mag BOVEN het toegangsvermogen (de
#   overschrijding wordt geregistreerd en gefactureerd). Variant 2 & 3 houden de
#   totale afname (verbruik + EV + batterij) ONDER het toegangsvermogen. Zo toont
#   de vergelijking de echte meerwaarde van sturing: binnen contract blijven i.p.v.
#   overschrijden/verhogen.
# Versie:        v1.8.4 (harde piekgrens: geen maandpiek-inflatie door sturing)
# Wijziging v1.8.4 vs v1.8.3: grid_in mag in de normale modus nooit boven de
#   NATUURLIJKE LASTPIEK (max(verbruik − PV) over de periode, begrensd op
#   contract). Zo blaast de sturing de (zekere) maandpiek niet op om (onzekere)
#   spot-arbitrage of onbalans te oogsten — waarde komt enkel uit wat ONDER de
#   bestaande lastpiek past; piekshaving eronder blijft toegelaten en beloond.
#   Toegepast in lp_dispatch_day, lp_dispatch_month_bsp (normale modus) en
#   lp_dispatch_day_stacked. Feasibility-modus behoudt big-M (last moet bediend).
# Versie:        v1.8.3 (LS/MS-verfijning capaciteitskost)
# Wijziging v1.8.3 vs v1.8.2: onderscheid gecontracteerde vs gerealiseerde
#   capaciteitskost. TOEGANGSVERMOGEN + BESCHIKBAAR VERMOGEN (MS-contracttermen;
#   op LS = 0) blijven SUNK op het gecontracteerde toegangsvermogen — de MS-
#   besparing van níet-verhogen komt via de twee-opstellingen-vergelijking. De
#   MAANDPIEK (capaciteitstarief, LS én MS) staat terug op de GEREALISEERDE
#   maandpiek (gem. van 12 maandpieken, ondergrens 2,5 kW), zodat piekshaving door
#   batterij/sturing z'n echte besparing toont (LS BatteryActive/SolarActive). De
#   LP straft weer de reële maandpiek, maar enkel met de realized-gefactureerde
#   termen (maandpiek B + transport-maandpiek D); toegangsvermogen/beschikbaar
#   zitten niet meer in de piekprikkel (sunk) → kop-ruimte tot contract vrij voor
#   arbitrage. Overschrijding (piek boven contract) blijft aan het hogere tarief.
# Versie:        v1.8.2 (capaciteit = gecontracteerd toegangsvermogen, sunk)
# Wijziging v1.8.2 vs v1.8.1: netkost op toegangsvermogen wordt aangerekend op
#   het GECONTRACTEERDE toegangsvermogen (aansluiting.max_afname_kw / factuur),
#   niet op de gerealiseerde piek. Die capaciteit is 'sunk': de sturing mag de
#   reeds-betaalde kop-ruimte volluit benutten (variant 2 & 3) zonder extra
#   netkost. Enkel piek BOVEN contract = overschrijding. BSP-LP straft nog enkel
#   piek boven contract (peak_over). Injectie: geen capaciteitskost (volluit).
#   Zonder contract-getal → fallback op gerealiseerde jaarpiek (echte EAN-
#   profielen leveren toegangsvermogen = hoogste maandpiek/12m aan).
# Versie:        v1.8.1 (laadpleinen + feasibility-first BSP-terugval)
# Wijziging v1.8.1 vs v1.8: PRIORITEIT haalbaarheid (Johan). Het maand-BSP-LP
#   valt bij infeasibiliteit (bv. krappe aansluiting + laadplein waar de batterij
#   de laadpiek energetisch niet kan dragen) NIET meer terug op een verloren maand
#   (grid_in/out=0 → €0 = onzin). Nieuw niveau 3 = HAALBAAR dispatch met gesoftende
#   fysieke aansluitings-caps (big-M + zware penalty): de last wordt altijd bediend,
#   batterij/shift maximaal ingezet, eventuele cap-overschrijding komt via
#   over_afn_hard/over_inj_hard als waarschuwing naar boven. Niveau 4 = noodval.
#   Volgorde: eerst voldoen (bestaand verbruik + laden) → modus 2 → modus 3.
# Wijziging v1.8 vs v1.7.1: nieuwe input `laadpleinen` (lijst). Per laadplein
#   (1 voertuigtype: aantal × km/jaar × kWh/km) wordt een flexibele EV-laadlast
#   opgebouwd binnen een venster (start-eind) op 5/6/7 dagen/week, begrensd door de
#   laadpunt-capaciteit. Sturing volgt de 3 varianten (onmiddellijk / shift op
#   spot+PV / shift op onbalans). Bestaande laadpleinen worden uit het basisverbruik
#   geschaald en als stuurbare last toegevoegd. Output: blok 'laadplein'. Zonder
#   `laadpleinen` is het gedrag identiek aan v1.7.1.
# Versie-basis:  v1.7.1 (3-sturingen — 'geen arbitrage'-modus voor variant 1)
# Wijziging v1.7.1 vs v1.7: nieuwe input-vlag `geen_arbitrage` (default False).
#   Wanneer True: de batterij mag zelfconsumptie + piekshaving doen maar GEEN
#   spot/IMB-arbitrage. Implementatie: vlakke dispatch-prijs (spot_forecast =
#   gemiddelde spot) + forceer plain lp_dispatch_day (stacked/BSP uit). De
#   facturatie blijft op de echte spot rekenen. Gebruikt als baseline (variant 1)
#   in de 3-sturingen-KPI. Alle bestaande paden ongewijzigd wanneer vlag afwezig.
# Geproduceerd:  2026-05-14
# Doelomgeving:  Railway (lucid-amazement-production.up.railway.app)
# Repo:          JohanMMK/fluctus-proxy (auto-deploy bij merge naar main)
# Vereist:       server.js v15.13+ (asymmetrie max_injectie_kw_hard veld)
# ============================================================================
"""
Fluctus Battery Dispatch Simulator v1.7
========================================
Sessie 7 — Strategie A: maand-niveau BSP-LP met expliciete monthly_peak-kost.

Doel: LP "voelt" de werkelijke Groep B / D capaciteit-kost in plaats van enkel
de zachte profielpiek-heuristiek penalty. LP kiest economisch optimale balans
tussen BSP-arbitrage-winst en stijging van het maandpiek-aggregaat.

Wijzigingen v1.7 vs v1.6:
  ARCHITECTUUR (BSP-LP) — lp_dispatch_month_bsp (nieuw, vervangt per-dag-loop):
  - Per kalendermaand bouwt run_simulation één LP over alle kwartieren in die
    maand (28-31 × 96 = 2688-2976 kwartieren). monthly_peak is een unieke
    LP-variabele die grid_in[t] in die maand bounded.
  - Objective bevat per-maand-share van Groep B + Groep D capaciteit-kosten:
      c_per_maand = tar_maandpiek_B / 12        (Groep B maandpiek-aggregaat)
                  + tar_tr_maandpiek_D          (Groep D transport-maandpiek)
                  + tar_jaarpiek_B / 12         (Groep B toegangsvermogen,
                                                 benadering uniform-spreid)
                  + tar_tr_beschikb_D / 12      (Groep D beschikbaar vermogen)
    monthly_peak[m] × c_per_maand wordt opgenomen in de objective.
  - SoC casadeert nu per kalendermaand (van laatste kwartier maand m naar
    eerste kwartier maand m+1). Voorheen casadeerde SoC per dag.
  - Per-dag spec_dev budget blijft behouden (n_dagen aparte LP-constraints
    binnen één maand-LP). Anti-regressie t.o.v. v1.6 paper-deviation gedrag.
  - Retry-ladder werkt nu per MAAND i.p.v. per dag:
      Niveau 0: spec_budget × 1
      Niveau 1: spec_budget × 10
      Niveau 2: spec_budget volledig verwijderd
      Niveau 3: maand verloren (alle dagen in die maand: grid_in/out = 0,
                SoC blijft constant). GEEN passieve fallback (consistent met
                v1.6 design beslissing 4.3).
  - Verwachte impact SMARTUNIT_v10 Sc4: subtotaal €14.898/jaar → ≤€13.500/jaar
    (+€1.500-2.500 extra besparing per jaar t.o.v. v1.6).

  DIAGNOSTICS — lp_diagnostics:
  - Nieuwe maand-niveau tellers: totaal_maanden, optimal_maanden,
    retry1_maanden, retry2_maanden, verloren_maanden.
  - Backwards-compat: optimal_dagen / retry1_dagen / retry2_dagen / verloren_dagen
    blijven aanwezig — afgeleid uit maand-tellers (dagen = aantal dagen in
    bijbehorende maand). Simulator.txt v1.18 badge-logica blijft werken.

  BACKWARDS-COMPAT:
  - Sc1-3 paden (skip_lp / pv_only): UNCHANGED, identieke output aan v1.6.
  - Niet-BSP LP-paden (lp_dispatch_day, lp_dispatch_day_stacked): UNCHANGED.
  - lp_dispatch_day_bsp blijft aanwezig (deprecated, niet meer aangeroepen
    vanuit run_simulation). Voor externe callers behoudt v1.6-gedrag.
  - Sc4 BSP+BESS: NIEUW gedrag (monthly_peak in objective) → andere output.

Wijzigingen v1.6 vs v1.5.2-diag:
  ARCHITECTUUR (LP) — alle drie LP-functies (lp_dispatch_day,
  lp_dispatch_day_bsp, lp_dispatch_day_stacked):
  - Verwijderd: over_afn_hard / over_inj_hard variabelen + pen_*_hard penalties.
    Reden: tegenstrijdig met hard variabele-bound = silent infeasibility mode
    (RCA defect 3 — zie RCA_sessie6_LP_bound_violation.md).
  - Behouden: over_afn_zacht / over_inj_zacht (informatief, kleine penalty op
    overschrijding van het zachte plafond — bestaand gedrag).
  - grid_out cap is nu APART van grid_in cap: max_injectie_kw_hard staat los
    van max_afname_kw_hard. Default door server.js = som fysieke inverters
    (pv.inverter_kw + batterij.kw). Asymmetrie afname↔injectie (Belgisch
    tarief: Groep B / D wegen op afname-piek, Groep C ≈ € 0 voor MS).
  - Status-check aangescherpt: ALLEEN 'Optimal' is acceptabel. 'Not Solved'
    en 'Infeasible' triggert nu warning + (in BSP) retry-ladder.
  - Post-solve validatie + clip: max(grid_in_vals) > cap → warning + clip op cap.
  - eps_penalty (1 €/MWh) op (grid_in + grid_out) toegevoegd aan lp_dispatch_day
    en lp_dispatch_day_stacked (was alleen in BSP). Anti-fake-volume.

  ARCHITECTUUR (BSP-retry) — lp_dispatch_day_bsp:
  - Interne helper _build_and_solve_bsp(spec_budget_multiplier) extract.
  - Retry-ladder bij niet-Optimal status:
      Niveau 1: spec_budget × 10  (verwachte oplos-rate ~95%)
      Niveau 2: spec_budget volledig verwijderen (~4% extra)
      Niveau 3: GEEN passieve fallback. Dag wordt overgeslagen, grid_in/out
                = 0 voor 96 kwartieren. SoC blijft op begin-waarde.
    Reden: passieve dispatch zou business-case kunstmatig optimistisch maken
    want werkelijk zou Fluctus op zo'n moment ook geen BSP-flex toepassen.

  FACTUUR — bereken_jaarfactuur:
  - Output gesplitst: jaarpiek_afname_kw + jaarpiek_injectie_kw als
    expliciete velden. toegangsvermogen_kw blijft als backwards-compat alias
    voor jaarpiek_afname_kw. winterpiek_afname_kw nieuw veld bewaart de
    v1.5-semantiek voor Elia transport-jaarpiek.
  - SEMANTIEK-WIJZIGING: jaarpiek_afname_kw was in v1.5 de WINTER-piek
    (nov-mrt, voor Elia transport). In v1.6 = max(maandpieken_afname).
    De Elia-transportberekening gebruikt nu winterpiek_afname_kw intern,
    zodat factuurbedragen IDENTIEK blijven.
  - Nieuwe parameter aansluiting (optioneel): wanneer meegegeven worden
    maandpieken > aansluiting in een aparte overschrijdings-bucket gerekend
    (twee-bucket Groep B). Bij None (default): v1.5-gedrag behouden.

  HOOFDLUS — run_simulation:
  - Vervangen: heeft_batterij switch (regel ~1837) door heeft_lp_output.
    Reden: bij PV-only + BSP zonder BESS draait de LP wel maar werd de
    LP-output genegeerd en passief gereconstrueerd (= pv_curt vergeten).
  - SoC-cascade sanity check: bij ongeldige soc[-1] (None / < 0 / > soc_max),
    log warning en reset naar 0.5 × soc_max.
  - lp_diagnostics: nieuwe output-velden totaal_dagen / optimal_dagen /
    retry1_dagen / retry2_dagen / verloren_dagen (lijst datums).
  - Aansluiting doorgegeven naar bereken_jaarfactuur.

  CLEAN-UP:
  - Alle [DIAG-1] t/m [DIAG-8c] log-blokken uit v1.5.1-diag en v1.5.2-diag
    verwijderd (waren tijdelijk voor RCA, niet voor productie).

Anti-regressie:
  - Sc1-3 (skip_lp / geen PV-injectie): identieke output aan v1.5.
  - Backwards-compat: factuur['toegangsvermogen_kw'] blijft = afname-jaarpiek.
  - Bestaande bewaarde scenarios laden zonder migratie.

Wijzigingen v1.5 (BaseCase Uitbreiding sessie 4 — periode-handling):
  - Nieuwe simulatieperiode-modus "specifiek": simulatieperiode.type='specifiek'
    laat de simulator exact de meegegeven [van, tot) periode draaien zonder
    extrapolatie naar volledig jaar. Bedoeld voor base-case-factuurvergelijking
    (bv. Smartunit januari 2026 over die exacte maand simuleren).
  - Bij type='specifiek' wordt 'jaarverbruik_mwh' geinterpreteerd als
    PERIODE-volume (= factuur-afname over [van, tot)), NIET als jaarvolume.
    Simulator berekent intern het effectief jaarverbruik via de profielfractie
    in periode (zelfde weekdag-bewuste mapping als project_jaarverbruik.py).
  - Effectief jaarverbruik wordt gebruikt voor Enwyse-staffel-tier en
    accijnzen-staffel-keuze (zodat klant niet in te lage schijf valt als
    periode-volume <<< jaarvolume).
  - Vaste-kost componenten (vaste_kost_leverancier, databeheer afname/injectie,
    vaste_vergoeding injectie, beschikbaar_vermogen, energiefonds) worden
    geprorateerd op n_kalendermaanden_in_periode / 12. Voor volledige jaren
    (12 maanden) verandert er niets — bewezen 0-regressie via diff.
  - Anti-regressie: alle wijzigingen aan bereken_jaarfactuur zijn additief via
    nieuwe default-parameters (effectief_jaarverbruik_voor_pricing=None,
    n_maanden=12 default). Calls zonder die parameters geven IDENTIEKE output.
  - Bestaande paden rolling12/kalenderjaar zijn ongewijzigd: type-veld optional,
    default = oude gedrag.

Wijzigingen v1.4:
  - BSP-modus (Niveau 3b): perfect IMB-foresight LP met:
    * forecast-met-ruis als nominatie (Optie E)
    * fysieke flex (PV-curtail, batterij) als BSP-edge
    * paper capture rate (gekalibreerd op 1.8% tegen externe simulator)
    * forecast_modus: conservatief / realistic / optimistisch (× 0.67/1.0/1.5)
  - KRITIEKE BUG FIX: passieve passthrough imbalance regende altijd op
    (∑ vol × (IMB-DAM)). Dat hoort 0 te zijn voor passive klanten.
    Live productie had hier een systematische fout.
  - Refactored bereken_jaarfactuur met optionele nom_afn_kw_all/nom_inj_kw_all
    voor BSP-decompositie. Backwards-compat met oude calls.
  - Input: bsp = { actief: bool, paper_capture_rate: float, 
                   forecast_modus: 'conservatief'|'realistic'|'optimistisch',
                   pv_curtailment_allowed: bool }

Wijzigingen v1.3:
  - PV-curtailment optie: cap PV op eigen verbruik wanneer DAM < drempel
    Input: pv_curtailment = { actief: bool, trigger_eur_mwh: float, strategie: 'cap_op_verbruik' }
  - Nieuwe KPI's: pv_curtailed_mwh, pv_curtailed_kwartieren,
                  pv_potentiele_productie_mwh, vermeden_injectie_kost_eur

Wijzigingen v1.2:
  - PV-KPI labels gecorrigeerd:
    * pct_zelfconsumptie  = pv_eigen / pv_totaal × 100   (was verwisseld)
    * pct_zelfvoorziening = pv_eigen / verbruik × 100    (was verwisseld)
  - Nieuwe expliciete velden: pv_eigen_verbruik_mwh, pv_injectie_mwh

Wijzigingen v1.1:
  - Leveringscontract werkt nu met staffel (Enwyse-stijl)
  - Markup/markdown worden auto-bepaald op basis van jaarverbruik_mwh
  - Vergroening (€/MWh) als aparte regel in groep A
  - Imbalance markup/markdown is fallback wanneer modus=forfaitair
  - Geen floor op injectievergoeding (kan negatief zijn)
  - Backwards-compatible: oude markup_eur_mwh/markdown_eur_mwh blijven werken

Input-structuur (top-level keys):
  - profiel_kwartier: list[35040]   (genormaliseerd, som=1.0, basisprofiel)
  - aanvullingen: { laadinfra: {...}|null, elektrificatie: {...}|null }
  - jaarverbruik_mwh: float          (basisprofiel volume)
  - pv: { kwp, specifiek_rendement_kwh_per_kwp, vorm_kwartier[35040], capex_eur }
  - batterij: { kw, kwh, dod_pct, rte_pct, capex_eur, max_cycli }
  - aansluiting: { max_afname_kw_zacht, max_afname_kw_hard,
                   max_injectie_kw_zacht, max_injectie_kw_hard,
                   tarief_overschrijding_afname_eur_per_kw_jaar,
                   tarief_overschrijding_injectie_eur_per_kw_jaar }
  - contract: { modus, markup_eur_mwh, markdown_eur_mwh,
                imb_forfait_afname, imb_forfait_injectie,
                vaste_kost_eur_maand, gsc_eur_mwh, wkk_eur_mwh,
                vergroening_eur_per_mwh, staffel,
                injectie_toegelaten }
                # NIEUW v1.1:
                #   staffel = list[{min_mwh, max_mwh, consumption_dam_markup,
                #                   consumption_imbalance_markup,
                #                   injection_dam_markdown,
                #                   injection_imbalance_markdown}]
                #   vergroening_eur_per_mwh = float
                # Als staffel aanwezig is wordt markup/markdown afgeleid uit schijf.
                # Als staffel ontbreekt valt het terug op markup_eur_mwh/markdown_eur_mwh.
  - netbeheer: { grd, spanning, tarieven: {...complete tariefset uit Overzicht 2026...} }
  - forecast: { sigma_da, sigma_imb, sigma_volume_verbruik_pct, sigma_volume_pv_pct }
  - markt: { spot_kwartier[N], imb_kwartier[N], timestamps[N] }
  - simulatieperiode: { van: "YYYY-MM-DD", tot: "YYYY-MM-DD",
                        type: "kalenderjaar" | "specifiek" (optional, default: kalenderjaar) }
                        # NIEUW v1.5: bij type="specifiek" wordt jaarverbruik_mwh
                        # geinterpreteerd als periode-volume (factuur-afname),
                        # niet als jaarvolume. Vaste-kost componenten worden
                        # geprorateerd op kalendermaanden-fractie.
  - random_seed: int (default 42, voor deterministische ruis)

Output-structuur: zie scenario-JSON spec in instructie.
"""

import sys
import json
import math
import logging
from datetime import datetime, timedelta
from typing import Any
import random

import pulp

# Logging gaat naar stderr (stdout is gereserveerd voor JSON-output)
logging.basicConfig(
    stream=sys.stderr,
    level=logging.INFO,
    format='[%(asctime)s] %(levelname)s: %(message)s',
    datefmt='%H:%M:%S',
)
log = logging.getLogger(__name__)


# =============================================================================
# UTILITIES
# =============================================================================

def parse_iso_date(s: str) -> datetime:
    """Parse YYYY-MM-DD naar datetime op middernacht."""
    return datetime.strptime(s, '%Y-%m-%d')


def quarter_index_in_year_2025(dt: datetime) -> int:
    """
    Voor weekdag-aligned profiel-lookup. Profielen starten op wo 1/1/2025.
    Gegeven een sim-datum, vind het kwartier-index in het 2025-profiel met:
      1. zelfde maand+dag
      2. weekdag matchend (schuif ±1, ±2, ±3 dagen tot match)
    """
    target_weekday = dt.weekday()  # 0=ma, 6=zo
    # Start: zelfde maand+dag in 2025
    try:
        candidate = datetime(2025, dt.month, dt.day, dt.hour, dt.minute)
    except ValueError:
        # 29 feb in een schrikkeljaar dat niet 2025 is → val terug op 28 feb
        candidate = datetime(2025, 2, 28, dt.hour, dt.minute)

    if candidate.weekday() == target_weekday:
        offset_days = 0
    else:
        # Probeer ±1, ±2, ±3 dagen
        offset_days = None
        for delta in [1, -1, 2, -2, 3, -3]:
            shifted = candidate + timedelta(days=delta)
            if shifted.weekday() == target_weekday:
                offset_days = delta
                break
        if offset_days is None:
            offset_days = 0  # fallback: geen match binnen ±3 dagen, gebruik origineel
        candidate = candidate + timedelta(days=offset_days)

    # Bereken kwartier-index in 2025: (dag_van_jaar - 1) * 96 + uur*4 + min/15
    jan1_2025 = datetime(2025, 1, 1)
    minutes_diff = (candidate - jan1_2025).total_seconds() / 60.0
    quarter_idx = int(minutes_diff / 15.0)
    # Begrens
    if quarter_idx < 0:
        quarter_idx = 0
    if quarter_idx >= 35040:
        quarter_idx = 35040 - 1
    return quarter_idx


def add_gaussian_noise(values: list, sigma: float, rng: random.Random) -> list:
    """Voeg Gaussiaanse ruis toe aan elke waarde (absoluut, niet pct)."""
    if sigma <= 0:
        return list(values)
    return [v + rng.gauss(0, sigma) for v in values]


def add_relative_noise(values: list, sigma_pct: float, rng: random.Random) -> list:
    """Voeg relatieve Gaussiaanse ruis toe (sigma als percentage van de waarde)."""
    if sigma_pct <= 0:
        return list(values)
    sigma_frac = sigma_pct / 100.0
    return [v * (1 + rng.gauss(0, sigma_frac)) for v in values]


# ─── Helpers voor periode-handling (v1.5 sessie 4) ──────────────────────────

def _n_kalendermaanden_in_periode(sim_timestamps: list) -> int:
    """
    Tel het aantal unieke (jaar, maand) tuples in sim_timestamps.
    Gebruikt voor prorata van vaste-kost componenten in bereken_jaarfactuur.
    
    Voorbeelden:
      - jan 2026 (2026-01-01 → 2026-02-01, exclusief tot): {(2026,1)} = 1
      - dec 2025 (2025-12-01 → 2026-01-01): {(2025,12)} = 1
      - jaar 2025 (2025-01-01 → 2026-01-01): 12 unieke tuples = 12
      - rolling12 apr→apr (2025-04-28 → 2026-04-27): typisch 13 (4 unieke maanden in 2025 + maanden in 2026)
    
    Voor het defaultpad (volledig jaar of rolling) blijft de caller op
    n_maanden=12 hardcoded en raakt deze helper niet — alleen het
    type="specifiek" pad gebruikt deze functie.
    """
    if not sim_timestamps:
        return 0
    seen = set()
    for ts in sim_timestamps:
        seen.add((ts.year, ts.month))
    return len(seen)


def _profielfractie_in_periode(basis_profiel: list, sim_timestamps: list) -> float:
    """
    Bereken de som van basis_profiel-waarden voor de kwartieren in
    sim_timestamps, via WEEKDAG-BEWUSTE 2025-mapping (zelfde radius-3
    logica als project_jaarverbruik.py).
    
    Gebruikt quarter_index_in_year_2025() — single source of truth voor
    mapping. Returnt typisch < 1.0 (basis_profiel heeft som=1.0 over heel
    jaar). Voor jan 2026 op een kantoorprofiel: ~0.085 (ongeveer 1/12,
    licht aangepast voor seizoenseffecten en weekdag-mapping).
    
    Wordt gebruikt om effectief_jaarverbruik te berekenen:
      effectief_jaarverbruik_mwh = periode_volume_mwh / profielfractie
    """
    if not basis_profiel or not sim_timestamps:
        return 0.0
    if len(basis_profiel) != 35040:
        log.warning(
            f"_profielfractie_in_periode: basis_profiel heeft {len(basis_profiel)} "
            f"waarden, verwacht 35040. Resultaat onbetrouwbaar."
        )
    totaal = 0.0
    for ts in sim_timestamps:
        idx = quarter_index_in_year_2025(ts)
        if 0 <= idx < len(basis_profiel):
            totaal += basis_profiel[idx]
    return totaal


# =============================================================================
# PROFIEL-OPBOUW
# =============================================================================

def build_consumption_profile(
    basis_profiel: list,          # 35040 waarden, som=1.0
    jaarverbruik_mwh: float,
    aanvullingen: dict,            # { laadinfra, elektrificatie }
    sim_timestamps: list,          # list[datetime] van N kwartieren in sim-periode
) -> list:
    """
    Bouw verbruiksprofiel in kW voor sim-periode.
    Returns: list[N] met kW-waarden per kwartier.
    """
    N = len(sim_timestamps)
    consumption_kw = [0.0] * N

    # Basisprofiel: kWh per kwartier = basis_profiel[idx_2025] * jaarverbruik_kwh
    jaarverbruik_kwh = jaarverbruik_mwh * 1000.0
    for i, ts in enumerate(sim_timestamps):
        idx2025 = quarter_index_in_year_2025(ts)
        kwh_kwartier = basis_profiel[idx2025] * jaarverbruik_kwh
        # kW = kWh / 0.25h
        consumption_kw[i] = kwh_kwartier * 4.0

    # Aanvulling laadinfra
    if aanvullingen and aanvullingen.get('laadinfra'):
        laadinfra = aanvullingen['laadinfra']
        prof = laadinfra.get('profiel_kwartier', [])
        vol_mwh = laadinfra.get('jaarvolume_mwh', 0)
        if prof and vol_mwh > 0 and len(prof) == 35040:
            vol_kwh = vol_mwh * 1000.0
            for i, ts in enumerate(sim_timestamps):
                idx2025 = quarter_index_in_year_2025(ts)
                kwh_kwartier = prof[idx2025] * vol_kwh
                consumption_kw[i] += kwh_kwartier * 4.0

    # Aanvulling elektrificatie
    if aanvullingen and aanvullingen.get('elektrificatie'):
        elektr = aanvullingen['elektrificatie']
        prof = elektr.get('profiel_kwartier', [])
        vol_mwh = elektr.get('jaarvolume_mwh', 0)
        if prof and vol_mwh > 0 and len(prof) == 35040:
            vol_kwh = vol_mwh * 1000.0
            for i, ts in enumerate(sim_timestamps):
                idx2025 = quarter_index_in_year_2025(ts)
                kwh_kwartier = prof[idx2025] * vol_kwh
                consumption_kw[i] += kwh_kwartier * 4.0

    # Aanvulling pv_zelfverbruik (v1.10.3): reconstrueer de BRUTO gebouw-demand bij een klant met
    # BESTAANDE PV. De factuur-afname is netto (na eigen zelfconsumptie); we tellen die zelfconsumptie
    # terug op — verdeeld over de ZONVORM (middagpiek), niet het standaardprofiel — zodat de LP-dispatch
    # de bruto-demand ziet én de bijbehorende PV-productie (pv.kwp = nieuw + bestaand) kan afzetten tegen
    # de eigen last vóór ze injecteert. Energiebalans blijft behouden: bruto-demand += zelfconsumptie en
    # PV-productie += bestaande productie, dus de netto grid-afname (facturatie) verandert niet — enkel
    # het middagsurplus wordt zichtbaar voor de batterij.
    if aanvullingen and aanvullingen.get('pv_zelfverbruik'):
        pvz = aanvullingen['pv_zelfverbruik']
        prof = pvz.get('profiel_kwartier', [])
        vol_mwh = pvz.get('jaarvolume_mwh', 0)
        if prof and vol_mwh > 0 and len(prof) == 35040:
            vol_kwh = vol_mwh * 1000.0
            for i, ts in enumerate(sim_timestamps):
                idx2025 = quarter_index_in_year_2025(ts)
                kwh_kwartier = prof[idx2025] * vol_kwh
                consumption_kw[i] += kwh_kwartier * 4.0

    return consumption_kw


def build_pv_profile(
    pv_vorm: list,                 # 35040 of N waarden, genormaliseerd op 1 over de periode
    kwp: float,
    specifiek_rendement: float,    # kWh/kWp/jaar
    sim_timestamps: list,
) -> list:
    """
    Returns: list[N] PV-productie in kW per kwartier.
    """
    N = len(sim_timestamps)
    if not pv_vorm or kwp <= 0:
        return [0.0] * N

    jaarproductie_kwh = kwp * specifiek_rendement

    # PV-vorm kan al N waarden zijn (uit Elia cache, sim-periode-specifiek) of 35040 (jaar).
    # We assumen sim-periode-specifiek (door Node geleverd), genormaliseerd op 1.
    if len(pv_vorm) == N:
        # Direct gebruiken
        return [pv_vorm[i] * jaarproductie_kwh * 4.0 for i in range(N)]
    elif len(pv_vorm) == 35040:
        # Project naar sim-periode via weekdag-alignment, daarna her-normaliseren
        prof_proj = [pv_vorm[quarter_index_in_year_2025(ts)] for ts in sim_timestamps]
        som = sum(prof_proj)
        if som > 0:
            prof_proj = [v / som for v in prof_proj]
        return [v * jaarproductie_kwh * 4.0 for v in prof_proj]
    else:
        # Onbekend formaat → return nullen
        log.warning(f"PV-vorm heeft {len(pv_vorm)} waarden, verwacht {N} of 35040. PV gezet op 0.")
        return [0.0] * N


# =============================================================================
# LAADPLEINEN — flexibele EV-laadvraag (v1.8)
# =============================================================================
# Model (Johan, 12/07/2026):
#   - Elk laadplein = 1 voertuigtype: aantal wagens × km/jaar × kWh/km = jaarenergie.
#   - Sessies binnen een venster (start-eind uur) op 5/6/7 dagen/week
#     (5=weekdagen, 6=+zaterdag, 7=+zondag). Dagenergie = jaarenergie / (dagen/week×52),
#     te leveren binnen het venster op elke laaddag.
#   - Vermogenscap = som laadpunten (AC22=22, DC160=160, DC300=300 kW).
#   - Sturing = 3 varianten: 'onmiddellijk' (variant 1, dom laden vanaf vensterstart),
#     'shift_spot' (variant 2: eerst PV-zelfconsumptie, dan goedkoopste spot-uren),
#     'shift_onbalans' (variant 3: idem maar prijs = min(spot, onbalans) → extra laden
#     bij zeer lage/negatieve onbalansprijs).
#   - Bestaand laadplein: energie zit al in het factuur-jaarverbruik → we schalen die
#     eruit en voegen het als een gewoon (stuurbaar) laadplein toe.

_LAADPUNT_KW = {'AC22': 22.0, 'DC160': 160.0, 'DC300': 300.0}

# v1.9.2 — standaard batterij-eenheid (Fluctus) voor de MINIMALE-ENERGIE-dimensionering
# van opstelling 2: het kleinste aantal van deze 2u-eenheden dat op de bestaande aansluiting
# 100% van de km levert met gespreid, energie-begrensd (spot-slim) laden.
_BATT_UNIT_KW = 120.0
_BATT_UNIT_KWH = 260.0
_BATT_DOD = 0.90
_MAX_BATT_UNITS = 40


def _is_laaddag(dt, dpw: int) -> bool:
    wd = dt.weekday()  # ma=0 .. zo=6
    if dpw >= 7:
        return True
    if dpw == 6:
        return wd <= 5   # ma-za
    return wd <= 4       # ma-vr


def _bezoekers_demand(sim_timestamps, paal_kw, vensters, dur_min, dpw, aantal_palen=1, base_seed=20260, wachtrij=False):
    """Betalende-bezoekers-plein: random sessies in 1..n vensters, elk `dur_min` lang aan
    `paal_kw`. Return per-kwartier VRAAG (kW) over de sim-periode. Reproduceerbaar (seed per dag).
    vensters = lijst van (start_uur, eind_uur, aantal_sessies).
    v1.14.1: `aantal_palen` begrenst het aantal GELIJKTIJDIGE sessies (fysieke palen). Meer
    gelijktijdige sessies dan palen kunnen niet laden → dat deel telt als gemist (geen vrije paal).
    De piek-vraag van het plein is dus max aantal_palen × paal_kw."""
    N = len(sim_timestamps)
    dem = [0.0] * N
    if paal_kw <= 0 or not vensters:
        return dem
    palen = max(1, int(aantal_palen or 1))
    dur_q = max(1, int(round(float(dur_min) / 15.0)))
    cnt = [0] * N   # aantal gelijktijdige sessies per kwartier (ongecapt)
    occ = [0] * N   # v1.17.0 wachtrij: bezette palen per kwartier
    per_dag = {}
    for i, ts in enumerate(sim_timestamps):
        per_dag.setdefault(ts.date(), []).append((i, ts.hour + ts.minute / 60.0))
    for dag, items in per_dag.items():
        if not _is_laaddag(sim_timestamps[items[0][0]], dpw):
            continue
        rng = random.Random(base_seed + dag.toordinal())
        day_idx = [i for (i, _u) in items]
        day_uur = [u for (_i, u) in items]
        if wachtrij:
            # v1.17.0: doorlopende tijdlijn (een sessie mag over middernacht lopen; venster-eind > 24 = volgende dag).
            #   Sessies op aankomstvolgorde; geen paal vrij → wachten tot er één vrijkomt (max. 24 u), anders gemist.
            d0 = day_idx[0] - int(round(day_uur[0] * 4))
            st_all = []
            for (u0, u1, n) in vensters:
                n = int(n or 0)
                if n <= 0:
                    continue
                st = [d0 + q for q in range(int(round(u0 * 4)), int(round(u1 * 4)))
                      if d0 + q >= 0 and d0 + q + dur_q <= N]
                if not st:
                    continue
                st_all += [rng.choice(st) for _ in range(n)]
            for k in sorted(st_all):
                kk, lim = k, min(N - dur_q, k + 96)
                while kk <= lim and any(occ[q] >= palen for q in range(kk, kk + dur_q)):
                    kk += 1
                if kk > lim:
                    continue
                for q in range(kk, kk + dur_q):
                    occ[q] += 1
                    cnt[q] += 1
            continue
        for (u0, u1, n) in vensters:
            n = int(n or 0)
            if n <= 0:
                continue
            starts = [k for k, u in enumerate(day_uur) if u0 <= u < u1 and k + dur_q <= len(day_idx)]
            if not starts:
                starts = [k for k, u in enumerate(day_uur) if u0 <= u < u1]
            if not starts:
                continue
            for _ in range(n):
                k = rng.choice(starts)
                for q in range(k, min(len(day_idx), k + dur_q)):
                    cnt[day_idx[q]] += 1
    for i in range(N):
        if cnt[i] > 0:
            dem[i] = min(cnt[i], palen) * paal_kw   # begrensd op het aantal fysieke palen
    return dem


def _laadplein_prep(inp: dict, sim_timestamps: list) -> dict:
    """Normaliseer de laadpleinen + bereken per plein cap_kw, dagenergie en de
    energie over de sim-periode (via het aantal laaddagen in de periode)."""
    pleinen_in = inp.get('laadpleinen') or []
    out = []
    tot_cap_kw = 0.0
    bestaand_periode_kwh = 0.0
    nieuw_periode_kwh = 0.0
    # Laaddagen per dagen/week-instelling tellen we één keer.
    datums = {}
    for ts in sim_timestamps:
        datums.setdefault(ts.date(), ts)
    def _n_laaddagen(dpw):
        return sum(1 for d, ts in datums.items() if _is_laaddag(ts, dpw))

    for p in pleinen_in:
        # ── Betalende bezoekers (v1.14): random sessies in 2 vensters, vaste duur aan paalvermogen.
        # Vraag komt uit vrije aansluitruimte + batterij (nooit verzwaren); rest = gemist. ──
        # v1.27.0 (Johan 19-11): 'kade' = snelladen tijdens laden/lossen van de EIGEN vloot — zelfde sessiemodel
        #   (vaste duur aan paal_kw, aantal_palen, vensters), maar modus 'kade' (geen betalend plein in de server).
        _tp = str(p.get('type_plein', '')).lower()
        if _tp in ('bezoekers', 'kade'):
            # v1.17.0: opgegeven paal_kw (vermogen per wagen) wint van het paaltype-default.
            paal_kw = float(p.get('paal_kw') or 0) or _LAADPUNT_KW.get(p.get('paaltype', 'AC22'), 22.0)
            dur_min = float(p.get('duur_min', 30) or 30)
            aantal_palen = max(1, int(p.get('aantal_palen', 1) or 1))
            # v1.31.0 (Johan 10-12, Vangheluwe): de reservepaal laadt nooit tegelijk op vol vermogen → de gelijktijdige
            #   sessies (en dus de piek van het plein) begrensd op gelijktijdig_max (EK ≥ 0.272.0); zonder veld = alle palen.
            _gmax = int(p.get('gelijktijdig_max') or 0)
            palen_gelijk = min(aantal_palen, _gmax) if _gmax > 0 else aantal_palen
            dpw = int(p.get('dagen_per_week', 7) or 7)
            if dpw not in (5, 6, 7):
                dpw = 7
            vensters = []
            for v in (p.get('vensters') or []):
                vs = float(v.get('start', 0) or 0); ve = float(v.get('eind', 24) or 24)
                ns = int(v.get('sessies', 0) or 0)
                if ns > 0 and ve > vs:
                    vensters.append((vs, ve, ns))
                elif ns > 0 and ve < vs and p.get('wachtrij'):
                    vensters.append((vs, 24.0 + ve, ns))   # v1.17.0: doorlopend nachtvenster (wachtrij-tijdlijn)
                elif ns > 0 and ve < vs:
                    # v1.17.0: nachtvenster (bv. 19→7 u) = vs–24 + 0–ve, sessies pro rata de uren.
                    h1, h2 = 24.0 - vs, ve
                    n1 = int(round(ns * h1 / (h1 + h2))) if (h1 + h2) > 0 else ns
                    if n1 > 0:
                        vensters.append((vs, 24.0, n1))
                    if ns - n1 > 0 and ve > 0:
                        vensters.append((0.0, ve, ns - n1))
            _gen = (str(p.get('paaltype', '')).upper() == 'GEN') or bool(p.get('_generator'))
            demand = _bezoekers_demand(sim_timestamps, paal_kw, vensters, dur_min, dpw, palen_gelijk,
                                       wachtrij=bool(p.get('wachtrij')) and not _gen)
            periode_kwh = sum(demand) * 0.25
            sessies_dag = sum(ns for (_a, _b, ns) in vensters)
            dur_q = max(1, int(round(dur_min / 15.0)))
            dag_kwh_req = sessies_dag * paal_kw * (dur_q * 0.25)
            rec = {
                'naam': p.get('naam', 'Bezoekersplein'), 'aantal': sessies_dag,
                'jaar_kwh': dag_kwh_req * dpw * 52, 'dag_kwh': dag_kwh_req,
                'cap_kw': (max(demand) if demand else 0.0),
                'v_start': 0, 'v_eind': 24, 'wrap': False, 'dpw': dpw,
                'bestaand': bool(p.get('bestaand')), 'periode_kwh': periode_kwh,
                'modus': ('kade' if _tp == 'kade' else 'bezoekers'), 'demand_kw': demand, 'paal_kw': paal_kw,
                'duur_min': dur_min, 'vensters': vensters, 'aantal_palen': aantal_palen,
                'generator': _gen,
                'dc_koppel': bool(p.get('dc_koppel')) and not _gen,   # v1.34.0: DC-lader op de batterij
                'net_begrensd': bool(p.get('net_begrensd')) and not _gen,   # v1.35.0: laden binnen het toegangsvermogen, rest uit de batterij
                'net_kva': (float(p.get('net_kva') or 0) if (p.get('net_begrensd') and not _gen) else 0.0),   # v1.35.0: manuele top (kVA)
            }
            out.append(rec)
            tot_cap_kw += rec['cap_kw']
            if rec['bestaand']:
                bestaand_periode_kwh += periode_kwh
            else:
                nieuw_periode_kwh += periode_kwh
            continue
        aantal = float(p.get('aantal', 0) or 0)
        kmj    = float(p.get('km_per_jaar', 0) or 0)
        kwh_km = float(p.get('kwh_per_km', 0) or 0)
        jaar_kwh = aantal * kmj * kwh_km
        dpw = int(p.get('dagen_per_week', 5) or 5)
        if dpw not in (5, 6, 7):
            dpw = 5
        v_start = float(p.get('venster_start', 8) or 0)
        v_eind  = float(p.get('venster_eind', 18) or 24)
        # v1.8.9: overnacht-/wrap-around-venster (v_eind <= v_start, bv. 18→8u)
        # wordt nu ondersteund. De sessie loopt van v_start op dag D tot v_eind
        # op dag D+1. venster_uren telt beide stukken samen.
        _wrap = v_eind <= v_start
        cap = 0.0
        for lp in (p.get('laadpunten') or []):
            cap += float(lp.get('aantal', 0) or 0) * _LAADPUNT_KW.get(lp.get('type'), 0.0)
        if p.get('cap_kw'):
            cap = float(p['cap_kw'])
        laaddagen_jaar = dpw * 52
        dag_kwh = jaar_kwh / laaddagen_jaar if laaddagen_jaar > 0 else 0.0
        # Als geen laadpunten opgegeven: default cap zodat de dagenergie in het
        # venster past (spreiding), zodat de sim niet vastloopt.
        venster_uren = max(0.25, ((24.0 - v_start) + v_eind) if _wrap else (v_eind - v_start))
        if cap <= 0 and dag_kwh > 0:
            cap = dag_kwh / venster_uren
        op_dagen = _n_laaddagen(dpw)
        periode_kwh = dag_kwh * op_dagen
        rec = {
            'naam': p.get('naam', 'laadplein'), 'aantal': aantal,
            'jaar_kwh': jaar_kwh, 'dag_kwh': dag_kwh, 'cap_kw': cap,
            'v_start': v_start, 'v_eind': v_eind, 'wrap': _wrap, 'dpw': dpw,
            'bestaand': bool(p.get('bestaand')), 'periode_kwh': periode_kwh,
        }
        out.append(rec)
        tot_cap_kw += cap
        if rec['bestaand']:
            bestaand_periode_kwh += periode_kwh
        else:
            nieuw_periode_kwh += periode_kwh
    # v1.23.0 (Johan 29-10): DC-laadbuffer (batterij op de DC-bus van de lader). Laadt over de HELE dag uit het net (binnen
    # de vrije aansluiting, zonder de AC-batterij) en levert ENKEL aan de voertuigen van een eigen wagenpark. Niet voor
    # arbitrage, onbalans of het gebouw — dat doet enkel de AC-batterij (batterijCustom).
    _dcb = inp.get('dc_buffer') or {}
    try:
        _dcb_kwh = max(0.0, float(_dcb.get('kwh', 0) or 0)); _dcb_kw = max(0.0, float(_dcb.get('kw', 0) or 0)) or _dcb_kwh
    except Exception:
        _dcb_kwh, _dcb_kw = 0.0, 0.0
    return {
        'dc_buffer': ({'kw': _dcb_kw, 'kwh': _dcb_kwh} if _dcb_kwh > 0 else None),
        'pleinen': out, 'tot_cap_kw': tot_cap_kw,
        'bestaand_periode_mwh': bestaand_periode_kwh / 1000.0,
        'nieuw_periode_mwh': nieuw_periode_kwh / 1000.0,
        'totaal_periode_mwh': (bestaand_periode_kwh + nieuw_periode_kwh) / 1000.0,
    }


def _bouw_ev_load(lp_prep: dict, sim_timestamps: list, spot: list, imb: list,
                  pv_kw: list, base_cons_kw: list, modus: str,
                  connection_kw: float = 1e12, battery_kw: float = 0.0,
                  per_plein_out: list = None, battery_kwh: float = None,
                  grid_first: bool = False):
    """v1.25.0: wrapper — batterij-energie met DOORLOPENDE laadtoestand over de dagen (zie versieheader).
    Zonder begrensde batterij (battery_kwh None/0 of battery_kw 0) → exact het oude gedrag."""
    if battery_kwh is None or battery_kwh <= 0 or battery_kw <= 0:
        return _bouw_ev_load_kern(lp_prep, sim_timestamps, spot, imb, pv_kw, base_cons_kw, modus,
                                  connection_kw=connection_kw, battery_kw=battery_kw, per_plein_out=per_plein_out,
                                  battery_kwh=battery_kwh, grid_first=grid_first)
    N = len(sim_timestamps)
    dagen = []
    dag_idx = {}
    for i, ts in enumerate(sim_timestamps):
        d = ts.date()
        if d not in dag_idx:
            dag_idx[d] = []
            dagen.append(d)
        dag_idx[d].append(i)
    eta = 0.95
    cap = float(battery_kwh)
    budget = None   # eerste pass: vol op elke dag (oud gedrag) → toetsen
    res = None
    for _it in range(6):
        uit = {}
        res = _bouw_ev_load_kern(lp_prep, sim_timestamps, spot, imb, pv_kw, base_cons_kw, modus,
                                 connection_kw=connection_kw, battery_kw=battery_kw, per_plein_out=None,
                                 battery_kwh=battery_kwh, grid_first=grid_first, _budget_in=budget, _batt_uit=uit)
        ev = res[0]
        # haalbare laadtoestand per dag (start vol): E(d+1) = min(cap, E(d) − uit(d)/η + bijladen(d)·η)
        nieuw = {}
        E = cap
        ok = True
        for d in dagen:
            nieuw[d] = max(0.0, E)
            u = uit.get(d, 0.0)
            if u > nieuw[d] + 1e-3:
                ok = False
            E = E - u / eta
            bij = 0.0
            for i in dag_idx[d]:
                vrij = connection_kw + max(0.0, pv_kw[i]) - base_cons_kw[i] - ev[i]
                if vrij > 1e-9:
                    bij += min(battery_kw, vrij) * 0.25
            E = min(cap, max(0.0, E) + bij * eta)
        if ok and budget is not None:
            break
        if ok and budget is None:
            break
        budget = nieuw
    if per_plein_out is not None:
        res = _bouw_ev_load_kern(lp_prep, sim_timestamps, spot, imb, pv_kw, base_cons_kw, modus,
                                 connection_kw=connection_kw, battery_kw=battery_kw, per_plein_out=per_plein_out,
                                 battery_kwh=battery_kwh, grid_first=grid_first, _budget_in=budget)
    return res


def _bouw_ev_load_kern(lp_prep: dict, sim_timestamps: list, spot: list, imb: list,
                  pv_kw: list, base_cons_kw: list, modus: str,
                  connection_kw: float = 1e12, battery_kw: float = 0.0,
                  per_plein_out: list = None, battery_kwh: float = None,
                  grid_first: bool = False, _budget_in: dict = None, _batt_uit: dict = None):
    """Bouw het EV-laadprofiel (kW/kwartier) voor alle laadpleinen samen, CONNECTION-AWARE:
    per kwartier laden we max = min(laadpunt-cap, vrije ruimte onder het toegangsvermogen
    (+ batterij-buffer)). We zetten dus nooit 'ineens alle vermogen' aan.

    v1.9.1 — ENERGIE-BEGRENSDE BATTERIJ-HEADROOM: de batterij levert extra headroom BOVEN de
    aansluiting, maar begrensd door haar bruikbare energie per laadsessie (battery_kwh, bruikbaar =
    kWh × DoD). Zonder deze grens telde de batterij als oneindig-energetisch vermogen, waardoor zelfs
    1 kleine batterij alle km leverde (100% overal). Nu put de batterij per sessie een energie-budget
    uit; is dat op, dan blijft enkel de aansluiting over → een te kleine batterij levert écht minder
    km (tekort > 0). battery_kwh=None ⇒ oud ongebonden gedrag (dimensioneringszoektocht ongewijzigd).
    Returnt (ev_load, tekort_kwh): tekort = dagenergie die NIET geladen raakte binnen het
    venster onder de aansluiting (drijft de dimensionering van verhoging/batterij).
    Modi: 'onmiddellijk' (variant 1, chronologisch vullen), 'shift_spot' (PV-zelfconsumptie
    dan goedkoopste spot), 'shift_onbalans' (idem maar prijs = min(spot, onbalans)).

    v1.9: per_plein_out (optioneel) — geef een lijst mee en die wordt gevuld met één dict
    per laadplein: {'naam', 'bestaand', 'cap_kw', 'dag_kwh', 'tekort_kwh', 'load_kw': [...]}.
    Nodig voor het laadplein-hoofdstuk in het financieel rapport (heatmap per plein).
    Bewust een out-parameter i.p.v. een extra returnwaarde: _bouw_ev_load wordt op zes
    plaatsen aangeroepen (o.a. in de binaire dimensioneringszoektocht) en die mogen niet
    breken. Zonder per_plein_out is het gedrag identiek."""
    import datetime as _dt
    N = len(sim_timestamps)
    ev = [0.0] * N
    dt_h = 0.25
    tekort_kwh = 0.0
    # v1.34.0: DC-gekoppelde lader — last op de DC-bus (batterij + hybride), niet op de aansluiting
    _dck_aan = (battery_kw > 0 and battery_kwh is not None and battery_kwh > 0 and modus != 'onmiddellijk'
                and any(r.get('dc_koppel') for r in (lp_prep.get('pleinen') or [])))
    _dck_dc_kw = (0.5 * float(battery_kwh)) if _dck_aan else 0.0   # DC-vermogen van de batterij (0,5 C op de bruikbare kWh)
    _dc_bus = [0.0] * N if _dck_aan else None    # kW per kwartier van de DC-bus naar de voertuigen
    _dc_hyb = [0.0] * N if _dck_aan else None    # deel dat op dat kwartier via de hybride uit het net komt
    lp_prep['_dc_bus_kw'] = _dc_bus
    per_dag = {}
    for i, ts in enumerate(sim_timestamps):
        per_dag.setdefault(ts.date(), []).append(i)

    def _uur(i):
        return sim_timestamps[i].hour + sim_timestamps[i].minute / 60.0

    # v1.9.1: batterij-energiebudget per laadsessie (gedeeld over pleinen op dezelfde start-dag).
    # None ⇒ ongebonden (oud gedrag: batterij = oneindige energie voor de headroom).
    _batt_ongebonden = (battery_kwh is None)
    _batt_budget = {}
    def _budget_start(dag):
        # v1.25.0: zonder _budget_in = oud gedrag (vol op elke dag); anders de doorlopende laadtoestand van de wrapper
        if _budget_in is not None:
            return max(0.0, min(float(battery_kwh), float(_budget_in.get(dag, battery_kwh))))
        return max(0.0, battery_kwh)
    # v1.23.0: DC-laadbuffer — dagbudget (kWh) gedeeld over alle wagenpark-pleinen van die dag.
    _dcb = lp_prep.get('dc_buffer') if isinstance(lp_prep, dict) else None
    _dcb_kw = float(_dcb['kw']) if _dcb else 0.0
    _dcb_kwh = float(_dcb['kwh']) if _dcb else 0.0
    _dcb_soc = [_dcb_kwh]   # v1.23.1: buffer-SOC loopt door over de dagen (weekend vult de buffer voor maandag), start vol

    def _dcb_bijladen(idxs_dag, pp=None):
        # Buffer bijladen uit het net op de goedkoopste kwartieren (PV-overschot eerst) van deze dag, binnen de vrije aansluiting
        # en het buffervermogen. Die netafname is laadenergie voor de voertuigen (komt later uit de buffer) → telt in ev[].
        if _dcb_kwh <= 0 or modus == 'onmiddellijk' or _dcb_soc[0] >= _dcb_kwh - 1e-9:
            return 0.0
        def _p(j):
            return min(spot[j], imb[j]) if modus == 'shift_onbalans' else spot[j]
        tot = 0.0
        for i in sorted(idxs_dag, key=lambda j: (0 if pv_kw[j] - base_cons_kw[j] > 0 else 1, _p(j))):
            ruimte = _dcb_kwh - _dcb_soc[0]
            if ruimte <= 1e-9:
                break
            vrij = min(_dcb_kw, _conn_vrij_kw(i))
            if vrij <= 1e-9:
                continue
            take = min(vrij * dt_h, ruimte)
            ev[i] += take / dt_h
            if pp is not None:
                pp['load_kw'][i] += take / dt_h   # telt als laadenergie van dit plein (km-rapportering)
            _dcb_soc[0] += take
            tot += take
        return tot

    def _conn_vrij_kw(i):
        # Vrije ruimte onder de AANSLUITING (zonder batterij), na wat al toegewezen is.
        return max(0.0, connection_kw - base_cons_kw[i] - ev[i] - (_dc_hyb[i] if _dc_hyb is not None else 0.0))

    # v1.28.0 (Johan 19-11): per-plein tracking vooraf aanmaken (zelfde volgorde als vroeger), daarna de bediening.
    _paren = []
    for rec in lp_prep['pleinen']:
        # v1.9: per-plein tracking (alleen wanneer de caller erom vraagt).
        _pp = None
        if per_plein_out is not None:
            _pp = {'naam': rec.get('naam', 'laadplein'), 'bestaand': bool(rec.get('bestaand')),
                   'cap_kw': rec.get('cap_kw', 0.0), 'dag_kwh': rec.get('dag_kwh', 0.0),
                   'periode_kwh': rec.get('periode_kwh', 0.0), 'aantal': rec.get('aantal', 0),
                   'modus': rec.get('modus'), 'tekort_kwh': 0.0, 'load_kw': [0.0] * N}
            per_plein_out.append(_pp)
        _paren.append((rec, _pp))
    _tk = [0.0]   # tekort (kWh) — lijst zodat de geneste functies het kunnen ophogen
    _dck_tk = [0.0]   # v1.34.0: waarvan op een DC-gekoppeld plein (geen verhoging van de aansluiting)
    lp_prep['_dc_tekort'] = _dck_tk
    _nb_tk = [0.0]   # v1.35.0: tekort op een plein «binnen het toegangsvermogen» (paal laadt trager; geen verhoging van de aansluiting)
    lp_prep['_nb_tekort'] = _nb_tk

    def _sessies(rec, _pp, idx_lijst, dc_eerst=False):
        # ── Betalende bezoekers / kade: vaste per-kwartier vraag, chronologisch geserveerd uit
        # vrije aansluitruimte + batterij (grid-first). Wat niet past = gemist (throttling). ──
        # v1.28.0: dc_eerst (kade + DC-laadbuffer, slim laden) → eerst uit de buffer aan de lader (SOC, buffervermogen),
        #   dan de vrije aansluiting, dan de AC-batterij. Wat uit de buffer komt, gaat niet over de aansluiting (geen ev[]).
        dem = rec.get('demand_kw') or []
        for i in idx_lijst:
            d = dem[i] if i < len(dem) else 0.0
            if d <= 1e-9:
                continue
            dag = sim_timestamps[i].date()
            if not _batt_ongebonden and dag not in _batt_budget:
                _batt_budget[dag] = _budget_start(dag)
            if _dck_aan and rec.get('dc_koppel'):
                # v1.34.0: DC-bus — het net via de hybride (≤ batterij-kW, binnen de vrije aansluiting), de rest uit de batterij (≤ 0,5 C)
                _hyb = max(0.0, min(battery_kw - _dc_hyb[i], _conn_vrij_kw(i)))
                _rem = _batt_budget.get(dag, 0.0)
                _bat = min(_dck_dc_kw - max(0.0, _dc_bus[i] - _dc_hyb[i]), _rem / dt_h) if _rem > 1e-9 else 0.0
                _srv = min(d, _hyb + max(0.0, _bat))
                if _srv > 0:
                    _uh = min(_srv, _hyb); _ub = _srv - _uh
                    _dc_bus[i] += _srv; _dc_hyb[i] += _uh
                    _batt_budget[dag] -= _ub * dt_h
                    if _batt_uit is not None and _ub > 0:
                        _batt_uit[dag] = _batt_uit.get(dag, 0.0) + _ub * dt_h
                    if _pp is not None:
                        _pp['load_kw'][i] += _srv
                _gm = d - _srv
                if _gm > 1e-9:
                    _tk[0] += _gm * dt_h; _dck_tk[0] += _gm * dt_h
                    if _pp is not None:
                        _pp['tekort_kwh'] += _gm * dt_h
                continue
            uit_dc = 0.0
            if dc_eerst and _dcb_soc[0] > 1e-9:
                uit_dc = min(d, _dcb_kw, _dcb_soc[0] / dt_h)
                _dcb_soc[0] -= uit_dc * dt_h
            d_net = d - uit_dc
            conn = _conn_vrij_kw(i)
            uit_grid = min(d_net, conn); rest = d_net - uit_grid
            if _batt_ongebonden:
                batt_av = battery_kw
            else:
                _rem = _batt_budget.get(dag, 0.0)
                batt_av = min(battery_kw, _rem / dt_h) if _rem > 1e-9 else 0.0
            uit_batt = min(rest, batt_av); served = uit_grid + uit_batt
            if served > 0:
                ev[i] += served
                if _pp is not None:
                    _pp['load_kw'][i] += served
                if not _batt_ongebonden:
                    _batt_budget[dag] -= uit_batt * dt_h
                    if _batt_uit is not None:
                        _batt_uit[dag] = _batt_uit.get(dag, 0.0) + uit_batt * dt_h
            gemist = d_net - served
            if gemist > 1e-9:
                _tk[0] += gemist * dt_h
                if rec.get('net_begrensd'):
                    _nb_tk[0] += gemist * dt_h   # v1.35.0
                if _pp is not None:
                    _pp['tekort_kwh'] += gemist * dt_h

    def _wagenpark_dag(rec, _pp, dag, idxs, bijladen=True):
        # Eén laadsessie (dag D) van een wagenpark-plein. bijladen=False (v1.28.0 dag-per-dag-pad): de buffer wordt
        # na alle pleinen van de dag bijgeladen i.p.v. per plein.
        cap, vs, ve = rec['cap_kw'], rec['v_start'], rec['v_eind']
        wrap = rec.get('wrap', False)
        if not wrap:
            # Gewoon dagvenster: vs <= uur < ve op dezelfde dag.
            venster = [i for i in idxs if vs <= _uur(i) < ve]
        else:
            # v1.8.9 overnacht/wrap-around: sessie start op dag D vanaf vs en
            # loopt door tot ve op dag D+1. Avonddeel (dag D, uur >= vs) +
            # ochtenddeel (dag D+1, uur < ve), chronologisch gesorteerd.
            _dnext = dag + _dt.timedelta(days=1)
            if _dnext not in per_dag:
                # Incomplete rand-sessie aan het einde van de periode (geen
                # ochtend erna) → overslaan, anders drijft die afgekapte sessie
                # de dimensionering kunstmatig op.
                return
            venster = [i for i in idxs if _uur(i) >= vs]
            venster += [i for i in per_dag[_dnext] if _uur(i) < ve]
            venster.sort()
        if not venster:
            return
        if modus == 'onmiddellijk':
            volgorde = list(venster)  # chronologisch
        else:
            surplus = dict((i, max(0.0, pv_kw[i] - base_cons_kw[i])) for i in venster)
            def _prijs(j):
                return min(spot[j], imb[j]) if modus == 'shift_onbalans' else spot[j]
            # PV-overschot-kwartieren eerst (zelfconsumptie), dan goedkoopste prijs.
            volgorde = sorted(venster, key=lambda j: (0 if surplus[j] > 0 else 1, _prijs(j)))
        resterend = [rec['dag_kwh']]   # in lijst zodat de nested _vul() 'm kan aanpassen
        # v1.23.1: DC-LAADBUFFER — eerst levert de buffer (SOC) aan de voertuigen (aan de lader, niet via het net); de rest
        # laadt zoals gewoonlijk in het venster. Na de dag laadt de buffer bij (zie _dcb_bijladen). Enkel bij slim laden.
        _dcb_lev = 0.0
        if _dcb_kwh > 0 and modus != 'onmiddellijk' and _dcb_soc[0] > 1e-9:
            _dcb_lev = min(_dcb_soc[0], resterend[0])
            _dcb_soc[0] -= _dcb_lev
            resterend[0] -= _dcb_lev
        if not _batt_ongebonden and dag not in _batt_budget:
            _batt_budget[dag] = _budget_start(dag)   # bruikbare batterij-energie voor deze sessie (v1.25.0: doorlopende laadtoestand)
        _pl_bij = {}   # bijdrage van DIT plein per kwartier vandaag (voor de cap over beide passes)
        def _batt_vrij_kw():
            if _batt_ongebonden:
                return battery_kw
            _rem = _batt_budget.get(dag, 0.0)
            return min(battery_kw, _rem / dt_h) if _rem > 1e-9 else 0.0
        def _vul(gebruik_batt):
            for i in volgorde:
                if resterend[0] <= 1e-9:
                    break
                conn_kw = _conn_vrij_kw(i)
                extra_batt = _batt_vrij_kw() if gebruik_batt else 0.0
                ruimte_cap = cap - _pl_bij.get(i, 0.0)
                if ruimte_cap <= 1e-9:
                    continue
                beschikbaar_kw = min(ruimte_cap, conn_kw + extra_batt)
                take = min(beschikbaar_kw * dt_h, resterend[0])
                if take > 0:
                    ev[i] += take / dt_h
                    _pl_bij[i] = _pl_bij.get(i, 0.0) + take / dt_h
                    if _pp is not None:
                        _pp['load_kw'][i] += take / dt_h
                    if not _batt_ongebonden:
                        # energie boven de vrije aansluiting komt uit de batterij → budget aframen
                        _uit_batt = max(0.0, take - conn_kw * dt_h)
                        _batt_budget[dag] -= _uit_batt
                        if _batt_uit is not None and _uit_batt > 0:
                            _batt_uit[dag] = _batt_uit.get(dag, 0.0) + _uit_batt
                    resterend[0] -= take
        if grid_first:
            # LADDER (Johan 16-08): 1) laad grid-first onder de aansluiting (transfo blijft heilig),
            # 2) batterij vult enkel de rest bij, 3) wat dan nog rest = echt tekort. Zo blijft de
            # batterij vrij voor arbitrage wanneer de laadvraag ruim onder het toegangsvermogen past.
            _vul(False)   # 1) grid alleen
            _vul(True)    # 2) batterij-headroom voor de rest
        else:
            _vul(True)    # oud gedrag: aansluiting + batterij samen (één pass)
        if resterend[0] > 1e-6:
            _tk[0] += resterend[0]  # paste niet onder de aansluiting in dit venster
            if _pp is not None:
                _pp['tekort_kwh'] += resterend[0]
        if bijladen:
            _dcb_bijladen(idxs, _pp)   # v1.23.1: na de laadsessie de buffer bijvullen (vrije aansluiting, goedkoopste kwartieren)

    # v1.28.0 (Johan 19-11): KADE + DC-LAADBUFFER (slim laden) → DAG PER DAG over alle pleinen, zodat de buffer-SOC
    #   chronologisch klopt: overdag levert de buffer aan de kade (snelladen tijdens laden/lossen), 's nachts aan het
    #   wagenpark, daarna (en op rustdagen, ook in het weekend) laadt hij bij uit de vrije aansluiting op de goedkoopste
    #   kwartieren. Zonder kade of zonder buffer: exact het oude pad (plein per plein).
    _dag_per_dag = (_dcb_kwh > 0 and modus != 'onmiddellijk'
                    and any(r.get('modus') == 'kade' for (r, _p) in _paren))
    if _dag_per_dag:
        _pp_buf = next((_p for (r, _p) in _paren if r.get('modus') not in ('bezoekers', 'kade')), None) \
            or next((_p for (r, _p) in _paren if r.get('modus') == 'kade'), None)
        # binnen de dag chronologisch op het begin van het venster (kade 11 u vóór de nachtsessie van 19 u)
        def _start_uur(r):
            if r.get('modus') in ('bezoekers', 'kade'):
                return min([v[0] for v in (r.get('vensters') or [])] or [0.0])
            return float(r.get('v_start', 0) or 0)
        _paren_dag = sorted(_paren, key=lambda rp: _start_uur(rp[0]))
        for dag, idxs in per_dag.items():
            for (rec, _pp) in _paren_dag:
                if rec.get('modus') in ('bezoekers', 'kade'):
                    _sessies(rec, _pp, idxs, dc_eerst=(rec.get('modus') == 'kade'))
                    continue
                if rec['dag_kwh'] <= 0 or rec['cap_kw'] <= 0:
                    continue
                if _is_laaddag(sim_timestamps[idxs[0]], rec['dpw']):
                    _wagenpark_dag(rec, _pp, dag, idxs, bijladen=False)
            _dcb_bijladen(idxs, _pp_buf)
        return ev, _tk[0]

    for (rec, _pp) in _paren:
        if rec.get('modus') in ('bezoekers', 'kade'):   # v1.27.0: kade = zelfde chronologische bediening
            _sessies(rec, _pp, range(N))
            continue
        if rec['dag_kwh'] <= 0 or rec['cap_kw'] <= 0:
            continue
        for dag, idxs in per_dag.items():
            if not _is_laaddag(sim_timestamps[idxs[0]], rec['dpw']):
                _dcb_bijladen(idxs, _pp)   # v1.23.1: rustdag → buffer vullen
                continue
            _wagenpark_dag(rec, _pp, dag, idxs)
    return ev, _tk[0]


def _laadplein_capaciteit(lp_prep: dict, sim_timestamps: list, spot: list, imb: list,
                          pv_kw: list, base_cons_kw: list, toegangsvermogen: float) -> dict:
    """Capaciteits-check + dimensionering (v1.8):
      - Past de EV-laadvraag binnen het venster onder het huidige toegangsvermogen?
      - Zo niet: (opstelling 1) minimale verhoging van het toegangsvermogen om alle energie
        er tijdens de sessie door te krijgen; (opstelling 2) minimale batterij (kW/kWh) om
        binnen het huidige toegangsvermogen te blijven."""
    leeg = {'voldoende': True, 'tekort_mwh': 0.0,
            'huidig_toegangsvermogen_kw': round(toegangsvermogen, 1),
            'benodigd_toegangsvermogen_kw': round(toegangsvermogen, 1), 'verhoging_kw': 0.0,
            'advies_batterij_kw': 0.0, 'advies_batterij_kwh': 0.0}
    if not lp_prep['pleinen'] or lp_prep['totaal_periode_mwh'] <= 0:
        return leeg

    # v1.8.8: dimensioneer op SLIM laden (shift_spot = variant 2), i.p.v. op dom
    # laden. Zo matcht de geadviseerde batterij hoe hij in de standaardsturing
    # (variant 2) echt draait, en vermijden we een mismatch die anders de
    # feasibility-terugval uitlokt.
    _DIM_MODUS = 'shift_spot'

    def _tekort(P, batt):
        _, t = _bouw_ev_load(lp_prep, sim_timestamps, spot, imb, pv_kw, base_cons_kw,
                             _DIM_MODUS, connection_kw=P, battery_kw=batt)
        return t

    short0 = _tekort(toegangsvermogen, 0.0)
    if short0 <= 1e-6:
        return leeg

    _bovengrens = toegangsvermogen + lp_prep['tot_cap_kw'] + (max(base_cons_kw) if base_cons_kw else 0) + 1.0
    # Opstelling 1 — minimale verhoging toegangsvermogen (geen batterij).
    lo, hi = toegangsvermogen, _bovengrens
    for _ in range(28):
        mid = (lo + hi) / 2.0
        if _tekort(mid, 0.0) <= 1e-6:
            hi = mid
        else:
            lo = mid
    verhoogd_P = hi
    # Opstelling 2 — MINIMALE ENERGIE (v1.9.2). Niet langer op piek-op-aanvraag (de oude
    # 2-uurs-piekregel), maar het KLEINSTE aantal standaard 2u-eenheden (120 kW / 260 kWh) dat
    # op de HUIDIGE aansluiting 100% van de km levert met gespreid, energie-begrensd (spot-slim)
    # laden. Zo dimensioneren we op de energie die de km strikt nodig hebben — de goedkoopste
    # oplossing (min. batterij, geen verzwaring) — consistent met het groeipad.
    _k = 0
    _tk = short0
    while _k < _MAX_BATT_UNITS and _tk > 1e-6:
        _k += 1
        _, _tk = _bouw_ev_load(lp_prep, sim_timestamps, spot, imb, pv_kw, base_cons_kw,
                               _DIM_MODUS, connection_kw=toegangsvermogen,
                               battery_kw=_k * _BATT_UNIT_KW,
                               battery_kwh=_k * _BATT_UNIT_KWH * _BATT_DOD)
    _bat_kw = _k * _BATT_UNIT_KW
    _bat_kwh = _k * _BATT_UNIT_KWH
    # diagnostiek: energie die met de gekozen batterij nog boven de aansluiting moet vloeien.
    evb, _ = _bouw_ev_load(lp_prep, sim_timestamps, spot, imb, pv_kw, base_cons_kw,
                           _DIM_MODUS, connection_kw=toegangsvermogen,
                           battery_kw=_bat_kw, battery_kwh=_bat_kwh * _BATT_DOD)
    _boven_kwh = sum(max(0.0, (base_cons_kw[i] + evb[i]) - toegangsvermogen)
                     for i in range(len(sim_timestamps))) * 0.25
    return {
        'voldoende': False, 'tekort_mwh': round(short0 / 1000.0, 3),
        'huidig_toegangsvermogen_kw': round(toegangsvermogen, 1),
        'benodigd_toegangsvermogen_kw': round(verhoogd_P, 1),
        'verhoging_kw': round(verhoogd_P - toegangsvermogen, 1),
        'advies_batterij_kw': round(_bat_kw, 1),
        'advies_batterij_kwh': round(_bat_kwh, 1),
        'advies_batterij_eenheden': _k,
        # diagnostiek: energie die met de gekozen batterij nog boven de aansluiting vloeit.
        'energie_boven_aansluiting_kwh': round(_boven_kwh, 1),
    }


# =============================================================================
# LEVERINGSCONTRACT — STAFFEL HELPER (v1.1)
# =============================================================================

def pick_schijf(jaarverbruik_mwh: float, staffel: list) -> dict:
    """
    Selecteer de juiste staffel-schijf op basis van jaarverbruik (in MWh).
    Schijven hebben min_mwh (inclusief) en max_mwh (exclusief).
    Returns: dict met de gekozen schijf, of None als geen match.
    """
    if not staffel:
        return None
    for schijf in staffel:
        mn = float(schijf.get('min_mwh', 0))
        mx = float(schijf.get('max_mwh', 1e12))
        if mn <= jaarverbruik_mwh < mx:
            return schijf
    # Fallback: laatste schijf (>1000)
    return staffel[-1]


def resolve_contract_pricing(contract: dict, jaarverbruik_mwh: float) -> dict:
    """
    Hydrateer markup/markdown uit staffel als die aanwezig is, anders gebruik
    de oude markup_eur_mwh/markdown_eur_mwh keys (backwards compatible).

    Returns een dict met expliciete velden voor de LP-loop:
      markup_dam, markdown_dam, markup_imb, markdown_imb,
      vergroening, vaste_kost_maand, modus
    """
    out = {}
    staffel = contract.get('staffel') or []
    schijf = pick_schijf(jaarverbruik_mwh, staffel) if staffel else None

    if schijf is not None:
        out['markup_dam'] = float(schijf.get('consumption_dam_markup', 0.0))
        out['markdown_dam'] = float(schijf.get('injection_dam_markdown', 0.0))
        out['markup_imb'] = float(schijf.get('consumption_imbalance_markup', 0.0))
        out['markdown_imb'] = float(schijf.get('injection_imbalance_markdown', 0.0))
        out['schijf_code'] = schijf.get('code', '')
        out['schijf_label'] = schijf.get('label', '')
    else:
        # Fallback op oude keys
        out['markup_dam'] = float(contract.get('markup_eur_mwh', 0.0))
        out['markdown_dam'] = float(contract.get('markdown_eur_mwh', 0.0))
        out['markup_imb'] = float(contract.get('imb_forfait_afname', 0.0))
        out['markdown_imb'] = float(contract.get('imb_forfait_injectie', 0.0))
        out['schijf_code'] = ''
        out['schijf_label'] = '(legacy)'

    # v1.22.0: leveranciersfee injectie per dossier (factuur) wint van de staffel.
    #          In forfaitair-modus (geen nominatie) rekent de factuur de fee via markdown_imb op het fysieke volume → daar zetten.
    _mdo = contract.get('markdown_dam_override', None)
    if _mdo is not None:
        try:
            _fee = max(0.0, float(_mdo))
            if contract.get('modus', 'passthrough') == 'forfaitair':
                out['markdown_dam'] = 0.0
                out['markdown_imb'] = _fee
            else:
                out['markdown_dam'] = _fee
        except (TypeError, ValueError):
            pass
    out['vergroening'] = float(contract.get('vergroening_eur_per_mwh', 0.0))
    out['vaste_kost_maand'] = float(contract.get('vaste_kost_eur_maand', 0.0))
    out['modus'] = contract.get('modus', 'passthrough')  # 'passthrough' | 'forfaitair'
    out['gsc'] = float(contract.get('gsc_eur_mwh', 0.0))
    out['wkk'] = float(contract.get('wkk_eur_mwh', 0.0))
    return out


# =============================================================================
# LP-DISPATCH PER DAG
# =============================================================================

def _natuurlijke_lastpiek_kw(consumption_kw: list, pv_kw: list) -> float:
    """v1.8.4: piek van de NATUURLIJKE afname (verbruik − PV, ondergrens 0) over
    de periode. De batterij/sturing mag grid_in nooit boven deze piek duwen: zo
    loopt de (zekere) maandpiek niet op om (onzekere) arbitrage/onbalans te
    oogsten. Piekshaving ONDER deze grens blijft toegelaten (en beloond)."""
    H = len(consumption_kw)
    if H == 0:
        return 0.0
    piek = 0.0
    for t in range(H):
        pv = pv_kw[t] if pv_kw and t < len(pv_kw) else 0.0
        netto = consumption_kw[t] - pv
        if netto > piek:
            piek = netto
    return max(0.0, piek)


def _gin_cap_normaal(consumption_kw: list, pv_kw: list, max_afname_hard: float) -> float:
    """grid_in-bovengrens in normale modus = min(contract, natuurlijke lastpiek).
    Bij verwaarloosbare last (< 0,5 kW) niet begrenzen (val terug op contract)."""
    p_nat = _natuurlijke_lastpiek_kw(consumption_kw, pv_kw)
    if p_nat <= 0.5:
        return max_afname_hard
    return min(max_afname_hard, math.ceil(p_nat))


def _tou_lijst(tarieven: dict):
    """v1.32.0: 24 uurwaarden (€/MWh) van een tijdsafhankelijk proportioneel nettarief, of None."""
    try:
        L = (tarieven or {}).get('tou_uur_eur_mwh')
        if isinstance(L, (list, tuple)) and len(L) == 24:
            return [float(x or 0.0) for x in L]
    except Exception:
        pass
    return None


def _tou_t(contract: dict, t: int) -> float:
    """v1.32.0: extra afname-volumekost (€/MWh) voor kwartier t van de LP-horizon (contract['_lp_tou'])."""
    L = (contract or {}).get('_lp_tou')
    if not L:
        return 0.0
    try:
        return float(L[t]) if 0 <= t < len(L) else 0.0
    except Exception:
        return 0.0


def _lp_volume_kosten(tarieven: dict, jaar_mwh: float):
    """v1.16.0: marginale VOLUME-kosten per MWh die de factuur aanrekent maar die niet in spot/markup/GSC/WKK/
    vergroening zitten → (afname_eur_mwh, injectie_eur_mwh) voor de LP-objective. Zelfde tariefsleutels als
    bereken_jaarfactuur (groep B proportioneel, D transport-kWh, E heffingen + accijns op de marginale schijf)."""
    t = tarieven or {}
    afn = ((0.0 if _tou_lijst(t) else float(t.get('proportioneel_eur_mwh', 0.0) or 0.0))   # v1.32.0: TOU per kwartier apart
           + float(t.get('transport_systeembeheer_eur_mwh', 0.0) or 0.0)
           + float(t.get('transport_reserves_eur_mwh', 0.0) or 0.0)
           + float(t.get('transport_marktintegratie_eur_mwh', 0.0) or 0.0)
           + float(t.get('odv_eur_mwh', 0.0) or 0.0)
           + float(t.get('surcharges_eur_mwh', 0.0) or 0.0)
           + float(t.get('soldes_eur_mwh', 0.0) or 0.0)
           + float(t.get('accijns_basis_eur_mwh', 0.0) or 0.0))
    staffel = t.get('accijnzen_staffel') or [(3, 14.21), (20, 14.21), (50, 12.09), (1000, 11.39), (9999999, 10.00)]
    marg = 0.0
    try:
        for grens, tarief in staffel:
            marg = float(tarief)
            if (jaar_mwh or 0.0) <= float(grens):
                break
    except Exception:
        marg = 0.0
    afn += marg
    inj = float(t.get('injectie_proportioneel_eur_mwh', 0.0) or 0.0)
    return max(0.0, afn), max(0.0, inj)


# v1.26.0 (Johan 03-11): MAXIMUMTARIEF IN DE STURING. Bindt de VREG-grens (netkost toegangsvermogen + maandpiek + kWh + ODV
#   + toeslagen ≤ maximumtarief × afgenomen MWh) in een maand al passief (zonder batterij), dan kost elke extra MWh afname die
#   maand het volle maximumtarief en levert een lagere piek niets op. De LP krijgt dan precies die marginale kosten (volume-
#   kost = maximumtarief i.p.v. kWh-tarief + ODV + toeslagen, maandpiek-prikkel 0). Zo arbitreert de batterij enkel nog als de
#   spread het maximumtarief + verliezen dekt — nooit meer een batterij die de netkost opdrijft (GIAX: +€ 3.953).
def _mt_maand_regime(tarieven: dict, contract_kw: float, cons_m: list, pv_m: list) -> bool:
    t = tarieven or {}
    tar_max = float(t.get('maximumtarief_eur_mwh', 0.0) or 0.0)
    if tar_max <= 0 or not cons_m:
        return False
    vol_mt = float(t.get('proportioneel_eur_mwh', 0.0) or 0.0) + float(t.get('odv_eur_mwh', 0.0) or 0.0) \
             + float(t.get('surcharges_eur_mwh', 0.0) or 0.0)
    load = [max(0.0, cons_m[i] - (pv_m[i] if pv_m and i < len(pv_m) else 0.0)) for i in range(len(cons_m))]
    mwh = sum(load) * 0.25 / 1000.0
    if mwh <= 0:
        return False
    piek = max(load) if load else 0.0
    piek = max(piek, 2.5) if piek > 0 else 0.0
    kost = (float(contract_kw or 0.0) * float(t.get('toegangsvermogen_eur_kw_jaar', 0.0) or 0.0) / 12.0
            + piek * float(t.get('maandpiek_eur_kw_jaar', 0.0) or 0.0) / 12.0 + vol_mt * mwh)
    return kost > tar_max * mwh


def _mt_lp_inputs(contract: dict, tarieven: dict, bindend: bool):
    """(contract, tarieven) voor één maand-LP: ongewijzigd, of met de marginale kosten onder het maximumtarief."""
    if not bindend:
        return contract, tarieven
    t = tarieven or {}
    vol_mt = float(t.get('proportioneel_eur_mwh', 0.0) or 0.0) + float(t.get('odv_eur_mwh', 0.0) or 0.0) \
             + float(t.get('surcharges_eur_mwh', 0.0) or 0.0)
    tar_max = float(t.get('maximumtarief_eur_mwh', 0.0) or 0.0)
    c2 = dict(contract or {})
    c2['_lp_vol_afn'] = max(0.0, float(c2.get('_lp_vol_afn', 0.0) or 0.0) - vol_mt + tar_max)
    t2 = dict(t)
    t2['maandpiek_eur_kw_jaar'] = 0.0
    return c2, t2


def _contract_kw_van(aansluiting: dict) -> float:
    a = aansluiting or {}
    try:
        v = float(a.get('toegangsvermogen_kw') or a.get('max_afname_kw_hard') or 0.0)
    except (TypeError, ValueError):
        v = 0.0
    return math.ceil(v) if v > 0 else 0.0


# v1.26.0 (Johan 03-11): LAAGSTE TOEGANGSVERMOGEN MET DEZE BATTERIJ. Gegeven de netto afname (verbruik − PV) per kwartier:
#   het kleinste P waarbij de batterij elke afname boven P kan leveren (vermogen én energie), en ze daarna onder P (vrije
#   ruimte onder P) weer bijlaadt. Start vol. Binair zoeken tussen max(last) − batterijvermogen en max(last).
def _tv_pmin_kw(load: list, kw_b: float, kwh_b: float, dod: float, rte: float) -> float:
    if not load:
        return 0.0
    p_nat = max(load)
    if kw_b <= 0 or kwh_b <= 0 or p_nat <= 0:
        return p_nat
    usable = kwh_b * (dod if dod <= 1.5 else dod / 100.0)
    r = rte if rte <= 1.5 else rte / 100.0
    eta = math.sqrt(r) if r > 0 else 1.0

    def ok(P):
        soc = usable
        for L in load:
            if L > P:
                need = L - P
                if need > kw_b + 1e-6:
                    return False
                e = need * 0.25 / eta
                if e > soc + 1e-6:
                    return False
                soc -= e
            else:
                room = min(kw_b, P - L)
                if room > 0:
                    soc = min(usable, soc + room * 0.25 * eta)
        return True

    lo = max(0.0, p_nat - kw_b)
    hi = p_nat
    if ok(lo):
        return lo
    for _ in range(30):
        mid = (lo + hi) / 2.0
        if ok(mid):
            hi = mid
        else:
            lo = mid
        if hi - lo < 0.5:
            break
    return hi


def lp_dispatch_day(
    consumption_kw: list,         # 96 kwartieren
    pv_kw: list,                  # 96 kwartieren
    spot_eur_mwh: list,           # 96 kwartieren (forecast)
    soc_start_kwh: float,         # SoC bij start van de dag
    batterij: dict,               # kw, kwh, dod_pct, rte_pct, capex, max_cycli
    aansluiting: dict,
    contract: dict,
    cyclus_kost_eur_per_kwh: float,
    imb_eur_mwh: list = None,     # v1.5 Stacked: IMB-prijs voor dispatch (None = gebruik spot)
) -> dict:
    """
    Run LP voor 96 kwartieren. Maximaliseer NPV - cyclus-kost - penalties.
    Returns: { p_charge[96], p_discharge[96], grid_in[96], grid_out[96], soc[97] }
    """
    H = 96
    dt_h = 0.25

    kw_batt = batterij['kw']
    kwh_batt = batterij['kwh']
    dod = batterij['dod_pct'] / 100.0 if batterij['dod_pct'] > 1.5 else batterij['dod_pct']
    rte = batterij['rte_pct'] / 100.0 if batterij['rte_pct'] > 1.5 else batterij['rte_pct']
    eta = math.sqrt(rte)  # symmetrische η voor laden/ontladen

    soc_min = 0.0  # absolute kWh
    soc_max = kwh_batt * dod

    # v1.6: Tegen-tarieven voor de ZACHTE overschrijdings-band. Hard cap zit nu
    # in de LpVariable upper bound (geen soft hard-penalty meer, want dat creëerde
    # silent failure-mode bij infeasibility — zie RCA defect 3).
    tar_afname_kw = aansluiting.get('tarief_overschrijding_afname_eur_per_kw_jaar', 62.47)
    tar_injectie_kw = aansluiting.get('tarief_overschrijding_injectie_eur_per_kw_jaar', 1.0)

    pen_afname_zacht = tar_afname_kw / 12.0   # €/kW per overschrijdingskwartier (benadering)
    pen_injectie_zacht = tar_injectie_kw / 12.0

    max_afname_zacht = aansluiting.get('max_afname_kw_zacht', 1e9)
    max_afname_hard = aansluiting.get('max_afname_kw_hard', 1e9)
    max_injectie_zacht = aansluiting.get('max_injectie_kw_zacht', 1e9)
    max_injectie_hard = aansluiting.get('max_injectie_kw_hard', 1e9)

    injectie_toegelaten = contract.get('injectie_toegelaten', True)
    if not injectie_toegelaten:
        max_injectie_zacht = 0.0
        max_injectie_hard = 0.0

    # Markup/markdown via staffel (v1.1) — resolve_contract_pricing kiest
    # automatisch de juiste schijf, of valt terug op legacy markup_eur_mwh.
    jaarverbruik_voor_pricing = contract.get('jaarverbruik_mwh', 0.0)
    if not jaarverbruik_voor_pricing:
        # Schat uit consumption_kw (deze functie krijgt 96-kwartier dag, dus extrapoleer)
        jaarverbruik_voor_pricing = sum(consumption_kw) * 0.25 * 365 / 1000.0
    pricing = resolve_contract_pricing(contract, jaarverbruik_voor_pricing)

    if pricing['modus'] == 'forfaitair':
        # Imbalance fallback: één forfait per MWh, geen passthrough
        markup_per_mwh = pricing['markup_imb']
        markdown_per_mwh = pricing['markdown_imb']
    else:
        # Passthrough (DAM): nominatie OK
        markup_per_mwh = pricing['markup_dam']
        markdown_per_mwh = pricing['markdown_dam']

    vergroening = pricing['vergroening']
    gsc = pricing['gsc']
    _vol_afn = float(contract.get('_lp_vol_afn', 0.0) or 0.0)   # v1.16.0
    _vol_inj = float(contract.get('_lp_vol_inj', 0.0) or 0.0)
    wkk = pricing['wkk']

    # v1.5 Stacked: gebruik IMB-prijs voor dispatch als meegegeven
    dispatch_prijs = imb_eur_mwh if imb_eur_mwh is not None else spot_eur_mwh

    # LP setup
    prob = pulp.LpProblem('battery_dispatch', pulp.LpMinimize)

    # v1.8.4: grid_in nooit boven de natuurlijke lastpiek (geen piek-inflatie
    # door arbitrage). Piekshaving eronder blijft mogelijk.
    _gin_cap = _gin_cap_normaal(consumption_kw, pv_kw, max_afname_hard)

    p_ch = [pulp.LpVariable(f'pch_{t}', 0, kw_batt) for t in range(H)]
    p_dis = [pulp.LpVariable(f'pdis_{t}', 0, kw_batt) for t in range(H)]
    grid_in = [pulp.LpVariable(f'gin_{t}', 0, _gin_cap) for t in range(H)]
    grid_out = [pulp.LpVariable(f'gout_{t}', 0, max_injectie_hard) for t in range(H)]
    soc = [pulp.LpVariable(f'soc_{t}', soc_min, soc_max) for t in range(H + 1)]
    # v1.6: alleen 'zacht' overschrijdings-tracking. De hard cap zit nu in de
    # LpVariable upper bound — geen aparte over_*_hard variabele meer.
    over_afn_zacht = [pulp.LpVariable(f'oaz_{t}', 0) for t in range(H)]
    over_inj_zacht = [pulp.LpVariable(f'oiz_{t}', 0) for t in range(H)]

    # Initiële SoC
    prob += soc[0] == soc_start_kwh

    # Power balance per kwartier:
    # consumption = pv + grid_in - grid_out + p_dis - p_ch
    for t in range(H):
        prob += grid_in[t] - grid_out[t] + p_dis[t] - p_ch[t] + pv_kw[t] == consumption_kw[t]
        # SoC update
        prob += soc[t + 1] == soc[t] + eta * p_ch[t] * dt_h - (1.0 / eta) * p_dis[t] * dt_h
        # Zachte overschrijdings-tracking (lineaire activatie):
        #   over_afn_zacht = max(0, grid_in - max_zacht)
        # De LP minimaliseert dit via objective. De HARDE bound zit in de
        # LpVariable upper bound (regel boven) — geen dubbele bound-mechanismen
        # zoals in v1.5 (zie RCA defect 3).
        prob += over_afn_zacht[t] >= grid_in[t] - max_afname_zacht
        prob += over_inj_zacht[t] >= grid_out[t] - max_injectie_zacht
        # Cosφ-constraint (gebundeld): laden + ontladen + grid niet allemaal tegelijk op max
        # Vereenvoudiging: omvormer-cap p_ch + p_dis ≤ kw_batt (mutually exclusive in praktijk)
        prob += p_ch[t] + p_dis[t] <= kw_batt

    # Objective: minimaliseer kost
    obj_terms = []
    # v1.6: anti-fake-volume eps op (grid_in + grid_out). Voorkomt dat LP
    # simultaan op de hard cap zit op beide richtingen alleen om penalties
    # rond te schuiven. 1 €/MWh is significant maar economisch verwaarloosbaar.
    eps_penalty = 1.0 / 1000.0
    for t in range(H):
        # Energiekost afname (€/kwartier): kW * 0.25 * (€/MWh) / 1000
        # v1.1: vergroening (€/MWh) wordt opgeteld bij afnameprijs.
        # Geen floor op injectieprijs — kan negatief zijn bij negatieve spot.
        prijs_afn_t = (dispatch_prijs[t] + markup_per_mwh + gsc + wkk + vergroening + _vol_afn + _tou_t(contract, t)) / 1000.0   # v1.16.0: + volume-kosten; v1.32.0: + TOU
        prijs_inj_t = (dispatch_prijs[t] - markdown_per_mwh - _vol_inj) / 1000.0
        obj_terms.append(prijs_afn_t * grid_in[t] * dt_h)
        obj_terms.append(-prijs_inj_t * grid_out[t] * dt_h)
        # Cyclus-kost: ontladen kost
        obj_terms.append(cyclus_kost_eur_per_kwh * p_dis[t] * dt_h)
        # Zachte overschrijdings-penalties (alleen op het deel boven het
        # zachte plafond — het deel boven het harde plafond kan in v1.6 niet
        # meer voorkomen want hard cap is variabele-bound).
        obj_terms.append(pen_afname_zacht * over_afn_zacht[t])
        obj_terms.append(pen_injectie_zacht * over_inj_zacht[t])
        # Anti-fake-volume eps
        obj_terms.append(eps_penalty * (grid_in[t] + grid_out[t]) * dt_h)

    prob += pulp.lpSum(obj_terms)

    solver = pulp.PULP_CBC_CMD(msg=0, timeLimit=10)
    status = prob.solve(solver)

    # v1.6: alleen Optimal is acceptabel. Bij Infeasible/Not Solved geeft CBC
    # soms tóch waarden voor variabelen die de bounds overschrijden — daarom
    # post-solve validatie + clip (anti silent-failure).
    status_str = pulp.LpStatus[status]
    if status_str != 'Optimal':
        log.warning(f"LP-status non-optimal: {status_str} — output kan onnauwkeurig zijn")

    # Extract values
    p_ch_vals = [max(0.0, pulp.value(v) or 0.0) for v in p_ch]
    p_dis_vals = [max(0.0, pulp.value(v) or 0.0) for v in p_dis]
    grid_in_vals = [pulp.value(v) or 0.0 for v in grid_in]
    grid_out_vals = [pulp.value(v) or 0.0 for v in grid_out]
    soc_vals = [pulp.value(v) or 0.0 for v in soc]

    # Post-solve clip (laatste defensie tegen CBC bound-violations).
    _tol = 0.01
    if grid_in_vals and max(grid_in_vals) > max_afname_hard + _tol:
        log.warning(
            f"LP grid_in bound-violation: max={max(grid_in_vals):.2f} > cap={max_afname_hard:.2f} — clip toegepast"
        )
        grid_in_vals = [min(v, max_afname_hard) for v in grid_in_vals]
    if grid_out_vals and max(grid_out_vals) > max_injectie_hard + _tol:
        log.warning(
            f"LP grid_out bound-violation: max={max(grid_out_vals):.2f} > cap={max_injectie_hard:.2f} — clip toegepast"
        )
        grid_out_vals = [min(v, max_injectie_hard) for v in grid_out_vals]
    if p_ch_vals and max(p_ch_vals) > kw_batt + _tol:
        log.warning(f"LP p_ch bound-violation: max={max(p_ch_vals):.2f} > cap={kw_batt:.2f} — clip toegepast")
        p_ch_vals = [min(v, kw_batt) for v in p_ch_vals]
    if p_dis_vals and max(p_dis_vals) > kw_batt + _tol:
        log.warning(f"LP p_dis bound-violation: max={max(p_dis_vals):.2f} > cap={kw_batt:.2f} — clip toegepast")
        p_dis_vals = [min(v, kw_batt) for v in p_dis_vals]

    return {
        'p_charge': p_ch_vals,
        'p_discharge': p_dis_vals,
        'grid_in': grid_in_vals,
        'grid_out': grid_out_vals,
        'soc': soc_vals,
        'over_afn_zacht': [pulp.value(v) or 0.0 for v in over_afn_zacht],
        'over_inj_zacht': [pulp.value(v) or 0.0 for v in over_inj_zacht],
        # v1.6: backwards-compat — over_*_hard worden nu altijd 0 geleverd
        # zodat callers die deze keys lazen niet breken. Het hard-overschrijden
        # van de cap zou in v1.6 niet meer mogelijk moeten zijn na clip.
        'over_afn_hard': [0.0] * H,
        'over_inj_hard': [0.0] * H,
        'lp_status': status_str,
    }


def lp_dispatch_month_arb(
    consumption_kw: list,         # H kwartieren — H = n_dagen × 96 voor één maand
    pv_kw: list,                  # H kwartieren
    spot_eur_mwh: list,           # H kwartieren (forecast voor dispatch-beslissing)
    soc_start_kwh: float,         # SoC bij start van de maand
    batterij: dict,               # kw, kwh, dod_pct, rte_pct, capex, max_cycli
    aansluiting: dict,
    contract: dict,
    cyclus_kost_eur_per_kwh: float,
    netbeheer_tarieven: dict,     # v1.11: maandpiek-kost in objective (piekshaving)
    imb_eur_mwh: list = None,     # optioneel: IMB-prijs voor dispatch (None = spot)
    ev_load_kw: list = None,      # v1.11.2: EV-deel van de last → tekort-slack (nooit Infeasible)
    dc_bus_kw: list = None,       # v1.34.0: DC-gekoppelde lader (last op de batterij, niet op de aansluiting)
) -> dict:
    """
    v1.11 — Maand-niveau ARBITRAGE-LP met piekshaving + zelfconsumptie.

    Zelfde economische kern als lp_dispatch_day (spot-arbitrage, cyclus-kost,
    zachte overschrijdings-penalties), maar:
      * H = n_dagen × 96 (hele kalendermaand) i.p.v. 96 → SoC cascadeert over de
        maand en zelfconsumptie mag over dag-grenzen heen geschoven worden.
      * één monthly_peak-variabele, bound door alle grid_in[t], met kost-term
        c_per_maand_kw × monthly_peak in de objective → de LP shaaft de maandpiek
        waar dat de gefactureerde capaciteitskost (maandpiek B + transport-maandpiek
        D) verlaagt. Zo verhuist piekshaving van de onbalans-windfall (B) naar de
        gegarandeerde base case (A).

    GEEN nominatie/deviation/onbalans-machinerie (dat is lp_dispatch_month_bsp).
    Zuivere day-ahead spot-arbitrage + passieve piekshaving/zelfconsumptie.

    Returns: { p_charge[H], p_discharge[H], grid_in[H], grid_out[H], soc[H+1],
               over_afn_zacht[H], over_inj_zacht[H], over_afn_hard[H],
               over_inj_hard[H], monthly_peak, lp_status }
    """
    H = len(consumption_kw)
    dt_h = 0.25

    kw_batt = batterij['kw']
    kwh_batt = batterij['kwh']
    dod = batterij['dod_pct'] / 100.0 if batterij['dod_pct'] > 1.5 else batterij['dod_pct']
    rte = batterij['rte_pct'] / 100.0 if batterij['rte_pct'] > 1.5 else batterij['rte_pct']
    eta = math.sqrt(rte)

    soc_min = 0.0
    soc_max = kwh_batt * dod

    tar_afname_kw = aansluiting.get('tarief_overschrijding_afname_eur_per_kw_jaar', 62.47)
    tar_injectie_kw = aansluiting.get('tarief_overschrijding_injectie_eur_per_kw_jaar', 1.0)
    pen_afname_zacht = tar_afname_kw / 12.0
    pen_injectie_zacht = tar_injectie_kw / 12.0

    max_afname_zacht = aansluiting.get('max_afname_kw_zacht', 1e9)
    max_afname_hard = aansluiting.get('max_afname_kw_hard', 1e9)
    max_injectie_zacht = aansluiting.get('max_injectie_kw_zacht', 1e9)
    max_injectie_hard = aansluiting.get('max_injectie_kw_hard', 1e9)

    injectie_toegelaten = contract.get('injectie_toegelaten', True)
    if not injectie_toegelaten:
        max_injectie_zacht = 0.0
        max_injectie_hard = 0.0

    # Contract-pricing (staffel) — zelfde als lp_dispatch_day
    jaarverbruik_voor_pricing = contract.get('jaarverbruik_mwh', 0.0)
    if not jaarverbruik_voor_pricing:
        n_dagen_m = max(1, H // 96)
        jaarverbruik_voor_pricing = sum(consumption_kw) * 0.25 * 365 / n_dagen_m / 1000.0
    pricing = resolve_contract_pricing(contract, jaarverbruik_voor_pricing)
    if pricing['modus'] == 'forfaitair':
        markup_per_mwh = pricing['markup_imb']
        markdown_per_mwh = pricing['markdown_imb']
    else:
        markup_per_mwh = pricing['markup_dam']
        markdown_per_mwh = pricing['markdown_dam']
    vergroening = pricing['vergroening']
    gsc = pricing['gsc']
    _vol_afn = float(contract.get('_lp_vol_afn', 0.0) or 0.0)   # v1.16.0
    _vol_inj = float(contract.get('_lp_vol_inj', 0.0) or 0.0)
    wkk = pricing['wkk']

    dispatch_prijs = imb_eur_mwh if imb_eur_mwh is not None else spot_eur_mwh

    # v1.11: piekshaving-prikkel op de GEREALISEERDE maandpiek. Identiek aan
    # lp_dispatch_month_bsp: enkel de op de piek gefactureerde capaciteitstermen
    # (maandpiek B / 12 + transport-maandpiek D) — toegangs/beschikbaar vermogen
    # zijn sunk (op contract) en zitten hier NIET in, zodat de LP de reeds-betaalde
    # kop-ruimte tot het toegangsvermogen vrij voor arbitrage gebruikt en de piek
    # enkel shaaft waar dat de maandpiek-kost écht verlaagt.
    _tar_maandpiek_B    = (netbeheer_tarieven or {}).get('maandpiek_eur_kw_jaar', 0.0)
    _tar_tr_maandpiek_D = (netbeheer_tarieven or {}).get('transport_maandpiek_eur_kw_mnd', 0.0)
    c_per_maand_kw = (_tar_maandpiek_B / 12.0) + _tar_tr_maandpiek_D

    prob = pulp.LpProblem('battery_dispatch_month_arb', pulp.LpMinimize)

    # v1.8.4-analoog: grid_in nooit boven de natuurlijke lastpiek (geen piek-inflatie
    # door arbitrage). Piekshaving eronder blijft mogelijk.
    _gin_cap = _gin_cap_normaal(consumption_kw, pv_kw, max_afname_hard)

    p_ch = [pulp.LpVariable(f'pch_{t}', 0, kw_batt) for t in range(H)]
    p_dis = [pulp.LpVariable(f'pdis_{t}', 0, kw_batt) for t in range(H)]
    grid_in = [pulp.LpVariable(f'gin_{t}', 0, _gin_cap) for t in range(H)]
    grid_out = [pulp.LpVariable(f'gout_{t}', 0, max_injectie_hard) for t in range(H)]
    soc = [pulp.LpVariable(f'soc_{t}', soc_min, soc_max) for t in range(H + 1)]
    over_afn_zacht = [pulp.LpVariable(f'oaz_{t}', 0) for t in range(H)]
    over_inj_zacht = [pulp.LpVariable(f'oiz_{t}', 0) for t in range(H)]
    # v1.11.2 (Johan 16-08): EV-TEKORT-SLACK. De transfo (grid_in ≤ _gin_cap) blijft HARD — nooit overschrijden.
    # Past de laadvraag zelfs met de batterij niet onder het toegangsvermogen, dan laadt de LP MINDER
    # (ev_tekort > 0, zwaar bestraft) i.p.v. Infeasible te worden. ev_tekort[t] ≤ het EV-deel van de last t.
    _ev_ub = [ (ev_load_kw[t] if (ev_load_kw and t < len(ev_load_kw)) else 0.0) for t in range(H) ]
    ev_tekort = [pulp.LpVariable(f'evt_{t}', 0, max(0.0, _ev_ub[t])) for t in range(H)]
    # v1.34.0: DC-gekoppelde lader — vaste last op de DC-bus (uit de laadtoestand), met tekort-slack (nooit infeasible)
    _dcb = [ (max(0.0, float(dc_bus_kw[t])) if (dc_bus_kw and t < len(dc_bus_kw)) else 0.0) for t in range(H) ]
    _dcm = [pulp.LpVariable(f'dcm_{t}', 0, _dcb[t]) for t in range(H)] if any(x > 0 for x in _dcb) else None

    # v1.11: één monthly_peak over de hele maand, bound door alle grid_in[t].
    monthly_peak = pulp.LpVariable('monthly_peak', 0, _gin_cap)
    # v1.16.0: afremmen IN de LP (enkel als contract['_lp_pv_curt']) → opslaan gaat vóór afremmen.
    _mag_curt = bool(contract.get('_lp_pv_curt', False))
    # v1.29.0: overschrijdt het PV-overschot de fysieke injectiegrens (cabine), dan MOET de LP kunnen afremmen (anders Infeasible)
    if (not _mag_curt) and max_injectie_hard < 1e8 and any((pv_kw[t] - consumption_kw[t]) > max_injectie_hard for t in range(H)):
        _mag_curt = True
    pv_curt = [pulp.LpVariable(f'pvc_{t}', 0, max(0.0, pv_kw[t])) for t in range(H)] if _mag_curt else None

    prob += soc[0] == soc_start_kwh

    for t in range(H):
        prob += grid_in[t] - grid_out[t] + p_dis[t] - p_ch[t] + (pv_kw[t] - (pv_curt[t] if pv_curt else 0)) + ev_tekort[t] == consumption_kw[t]
        prob += soc[t + 1] == soc[t] + eta * p_ch[t] * dt_h - (1.0 / eta) * p_dis[t] * dt_h - (((1.0 / eta) * (_dcb[t] - _dcm[t]) * dt_h) if _dcm else 0)
        prob += monthly_peak >= grid_in[t]  # v1.11 piekshaving
        prob += over_afn_zacht[t] >= grid_in[t] - max_afname_zacht
        prob += over_inj_zacht[t] >= grid_out[t] - max_injectie_zacht
        prob += p_ch[t] + p_dis[t] <= kw_batt

    obj_terms = []
    eps_penalty = 1.0 / 1000.0
    for t in range(H):
        prijs_afn_t = (dispatch_prijs[t] + markup_per_mwh + gsc + wkk + vergroening + _vol_afn + _tou_t(contract, t)) / 1000.0   # v1.16.0: + volume-kosten; v1.32.0: + TOU
        prijs_inj_t = (dispatch_prijs[t] - markdown_per_mwh - _vol_inj) / 1000.0
        obj_terms.append(prijs_afn_t * grid_in[t] * dt_h)
        obj_terms.append(-prijs_inj_t * grid_out[t] * dt_h)
        obj_terms.append(cyclus_kost_eur_per_kwh * p_dis[t] * dt_h)
        obj_terms.append(pen_afname_zacht * over_afn_zacht[t])
        obj_terms.append(pen_injectie_zacht * over_inj_zacht[t])
        obj_terms.append(eps_penalty * (grid_in[t] + grid_out[t]) * dt_h)
    # v1.11: piekshaving-kost op de gerealiseerde maandpiek
    obj_terms.append(c_per_maand_kw * monthly_peak)
    # v1.11.2: zware straf op niet-geladen EV — laden gaat vóór verdienen (ladder-stap 3 = ultieme fallback).
    obj_terms.append(1000.0 * pulp.lpSum(ev_tekort) * dt_h)
    if _dcm:
        obj_terms.append(1000.0 * pulp.lpSum(_dcm) * dt_h)   # v1.34.0

    prob += pulp.lpSum(obj_terms)

    # Maand-LP (arbitrage) is groter dan dag-LP maar veel lichter dan het BSP-maand-
    # LP (geen nominatie/deviation-variabelen). 30s timeLimit is ruime marge.
    solver = pulp.PULP_CBC_CMD(msg=0, timeLimit=30)
    status = prob.solve(solver)
    status_str = pulp.LpStatus[status]
    if status_str != 'Optimal':
        log.warning(f"Maand-arbitrage-LP non-optimal: {status_str} — output kan onnauwkeurig zijn")

    p_ch_vals = [max(0.0, pulp.value(v) or 0.0) for v in p_ch]
    p_dis_vals = [max(0.0, pulp.value(v) or 0.0) for v in p_dis]
    grid_in_vals = [pulp.value(v) or 0.0 for v in grid_in]
    grid_out_vals = [pulp.value(v) or 0.0 for v in grid_out]
    soc_vals = [pulp.value(v) or 0.0 for v in soc]

    _tol = 0.01
    if grid_in_vals and max(grid_in_vals) > max_afname_hard + _tol:
        grid_in_vals = [min(v, max_afname_hard) for v in grid_in_vals]
    if grid_out_vals and max(grid_out_vals) > max_injectie_hard + _tol:
        grid_out_vals = [min(v, max_injectie_hard) for v in grid_out_vals]
    if p_ch_vals and max(p_ch_vals) > kw_batt + _tol:
        p_ch_vals = [min(v, kw_batt) for v in p_ch_vals]
    if p_dis_vals and max(p_dis_vals) > kw_batt + _tol:
        p_dis_vals = [min(v, kw_batt) for v in p_dis_vals]

    return {
        'p_charge': p_ch_vals,
        'p_discharge': p_dis_vals,
        'grid_in': grid_in_vals,
        'grid_out': grid_out_vals,
        'soc': soc_vals,
        'over_afn_zacht': [pulp.value(v) or 0.0 for v in over_afn_zacht],
        'over_inj_zacht': [pulp.value(v) or 0.0 for v in over_inj_zacht],
        'over_afn_hard': [0.0] * H,
        'over_inj_hard': [0.0] * H,
        'monthly_peak': pulp.value(monthly_peak) or 0.0,
        'ev_tekort_kwh': sum((pulp.value(v) or 0.0) for v in ev_tekort) * dt_h,   # v1.11.2
        'dc_tekort_kwh': (sum((pulp.value(v) or 0.0) for v in _dcm) * dt_h if _dcm else 0.0),   # v1.34.0
        'pv_curtailed_kw': ([max(0.0, pulp.value(v) or 0.0) for v in pv_curt] if pv_curt else [0.0] * H),   # v1.16.0
        'lp_status': status_str,
    }


def lp_dispatch_day_bsp(
    consumption_kw: list,         # 96 kwartieren — werkelijk verbruik
    pv_kw: list,                  # 96 kwartieren — werkelijk PV (potentieel, vóór curtailment)
    spot_eur_mwh: list,           # 96 kwartieren — DAM (D-1 bekend)
    imb_eur_mwh: list,            # 96 kwartieren — IMB werkelijk (perfect foresight!)
    soc_start_kwh: float,
    batterij: dict,
    aansluiting: dict,
    contract: dict,
    cyclus_kost_eur_per_kwh: float,
    daily_paper_risk_mwh: float,  # max ∑(dev_pos+dev_neg) × dt / 1000 per dag in MWh
    pv_curtailment_allowed: bool, # of LP PV mag curtailen (anders pv_curtail=0)
    consumption_forecast_kw: list = None,  # v1.4: forecast (= nominatie) — None=geen ruis
    pv_forecast_kw: list = None,           # v1.4: forecast (= nominatie) — None=geen ruis
) -> dict:
    """
    BSP-uitbreiding van lp_dispatch_day. Realistisch model:
      - Nominatie = verwachte werkelijke positie (vast, op basis van consumption-pv).
        BSP heeft GEEN vrijheid om te kunstmatig te ondernomineren of overnomineren.
      - LP beslist over:
        1. PV curtailment (fysieke flexibiliteit)
        2. Batterij dispatch (fysieke flexibiliteit)
        3. Papier-deviation: dev_pos/dev_neg t.o.v. nominatie, binnen risk-budget.
           Dit is een financiële swap: deel van volume wordt via IMB afgerekend ipv DAM.

    Realisatie balans:
      grid_in[t] - grid_out[t]
        = consumption[t] - (pv[t] - pv_curtail[t]) + p_ch[t] - p_dis[t]   (fysiek)
        = nom_net[t] + (- pv_curtail[t] + p_ch[t] - p_dis[t]) + (dev_pos[t] - dev_neg[t])
      waarbij nom_net[t] = consumption[t] - pv[t]  (vast)

    DAM-tak rekent op nom_net (afgerekend tegen DAM met markup/markdown).
    IMB-tak rekent op (fysieke-flex + papier-dev) tegen IMB (geen markup).

    v1.6: retry-ladder bij niet-Optimal status. Drie niveaus, geen passieve
    fallback (zie RCA defect 3 + design beslissing 4.3).

    Returns: zelfde keys als lp_dispatch_day + BSP-extra:
      - nom_dam_kw[96]: vaste nominatie (afname-positief)
      - dev_kw[96]: dev_pos - dev_neg
      - pv_curtailed_kw[96]
      - nom_revenue_eur, dev_revenue_eur
      - lp_status: 'Optimal' / 'retry1_optimal' / 'retry2_optimal' / 'verloren'
      - retry_level: 0 / 1 / 2 / 3 (3 = verloren)
    """
    H = 96
    dt_h = 0.25

    kw_batt = batterij['kw']
    kwh_batt = batterij['kwh']
    dod = batterij['dod_pct'] / 100.0 if batterij['dod_pct'] > 1.5 else batterij['dod_pct']
    rte = batterij['rte_pct'] / 100.0 if batterij['rte_pct'] > 1.5 else batterij['rte_pct']
    eta = math.sqrt(rte)

    soc_min = 0.0
    soc_max = kwh_batt * dod

    # v1.6: alleen ZACHTE overschrijdings-penalties. Harde bounds zitten in
    # LpVariable upper bounds — geen aparte over_*_hard variabelen meer (RCA defect 3).
    tar_afname_kw = aansluiting.get('tarief_overschrijding_afname_eur_per_kw_jaar', 62.47)
    tar_injectie_kw = aansluiting.get('tarief_overschrijding_injectie_eur_per_kw_jaar', 1.0)
    pen_afname_zacht = tar_afname_kw / 12.0
    pen_injectie_zacht = tar_injectie_kw / 12.0

    max_afname_zacht = aansluiting.get('max_afname_kw_zacht', 1e9)
    max_afname_hard = aansluiting.get('max_afname_kw_hard', 1e9)
    max_injectie_zacht = aansluiting.get('max_injectie_kw_zacht', 1e9)
    max_injectie_hard = aansluiting.get('max_injectie_kw_hard', 1e9)

    injectie_toegelaten = contract.get('injectie_toegelaten', True)
    if not injectie_toegelaten:
        max_injectie_zacht = 0.0
        max_injectie_hard = 0.0

    jaarverbruik_voor_pricing = contract.get('jaarverbruik_mwh', 0.0)
    if not jaarverbruik_voor_pricing:
        jaarverbruik_voor_pricing = sum(consumption_kw) * 0.25 * 365 / 1000.0
    pricing = resolve_contract_pricing(contract, jaarverbruik_voor_pricing)

    markup_per_mwh = pricing['markup_dam']
    markdown_per_mwh = pricing['markdown_dam']
    vergroening = pricing['vergroening']
    gsc = pricing['gsc']
    _vol_afn = float(contract.get('_lp_vol_afn', 0.0) or 0.0)   # v1.16.0
    _vol_inj = float(contract.get('_lp_vol_inj', 0.0) or 0.0)
    wkk = pricing['wkk']

    # ── NOMINATIE = forecast met ruis (referentie voor speculation budget) ──
    cons_for_nom = consumption_forecast_kw if consumption_forecast_kw is not None else consumption_kw
    pv_for_nom = pv_forecast_kw if pv_forecast_kw is not None else pv_kw
    forecast_afn = [max(cons_for_nom[t] - pv_for_nom[t], 0) for t in range(H)]
    forecast_inj = [max(pv_for_nom[t] - cons_for_nom[t], 0) for t in range(H)]
    nom_net = [cons_for_nom[t] - pv_for_nom[t] for t in range(H)]  # behouden voor return

    def _build_and_solve_bsp(spec_budget_multiplier: float, label: str):
        """
        v1.6 retry-helper: bouwt en solveert het BSP-LP met een gegeven
        spec_budget_multiplier toegepast op daily_paper_risk_mwh.

        multiplier=1.0  → normale spec_budget (eerste poging)
        multiplier=10.0 → relaxed spec_budget (retry niveau 1)
        multiplier=-1   → spec_budget volledig verwijderd (retry niveau 2)

        Returns tuple (status_str, result_dict) waar result_dict alle
        relevante arrays bevat.
        """
        prob = pulp.LpProblem(f'battery_dispatch_bsp_{label}', pulp.LpMinimize)

        p_ch = [pulp.LpVariable(f'pch_{t}', 0, kw_batt) for t in range(H)]
        p_dis = [pulp.LpVariable(f'pdis_{t}', 0, kw_batt) for t in range(H)]
        grid_in = [pulp.LpVariable(f'gin_{t}', 0, max_afname_hard) for t in range(H)]
        grid_out = [pulp.LpVariable(f'gout_{t}', 0, max_injectie_hard) for t in range(H)]
        soc = [pulp.LpVariable(f'soc_{t}', soc_min, soc_max) for t in range(H + 1)]
        over_afn_zacht = [pulp.LpVariable(f'oaz_{t}', 0) for t in range(H)]
        over_inj_zacht = [pulp.LpVariable(f'oiz_{t}', 0) for t in range(H)]

        if pv_curtailment_allowed:
            pv_curt = [pulp.LpVariable(f'pvc_{t}', 0, max(pv_kw[t], 0)) for t in range(H)]
        else:
            pv_curt = [pulp.LpVariable(f'pvc_{t}', 0, 0) for t in range(H)]

        # Nominatie als LP-variabele met fysieke richting-constraint
        nom_afn = []
        nom_inj = []
        for t in range(H):
            if forecast_afn[t] > 0:
                nom_afn.append(pulp.LpVariable(f'nafn_{t}', 0, max_afname_hard))
                nom_inj.append(pulp.LpVariable(f'ninj_{t}', 0, 0))
            else:
                nom_afn.append(pulp.LpVariable(f'nafn_{t}', 0, 0))
                nom_inj.append(pulp.LpVariable(f'ninj_{t}', 0, max_injectie_hard))

        spec_dev_pos = [pulp.LpVariable(f'sd_p_{t}', 0) for t in range(H)]
        spec_dev_neg = [pulp.LpVariable(f'sd_n_{t}', 0) for t in range(H)]

        prob += soc[0] == soc_start_kwh

        for t in range(H):
            prob += grid_in[t] - grid_out[t] + p_dis[t] - p_ch[t] + (pv_kw[t] - pv_curt[t]) == consumption_kw[t]
            prob += soc[t + 1] == soc[t] + eta * p_ch[t] * dt_h - (1.0 / eta) * p_dis[t] * dt_h
            prob += over_afn_zacht[t] >= grid_in[t] - max_afname_zacht
            prob += over_inj_zacht[t] >= grid_out[t] - max_injectie_zacht
            prob += p_ch[t] + p_dis[t] <= kw_batt
            prob += (nom_afn[t] - nom_inj[t]) - (forecast_afn[t] - forecast_inj[t]) == spec_dev_pos[t] - spec_dev_neg[t]

        # Speculation budget volgens multiplier
        if spec_budget_multiplier >= 0 and daily_paper_risk_mwh >= 0:
            effective_budget = daily_paper_risk_mwh * spec_budget_multiplier
            spec_total = pulp.lpSum(spec_dev_pos[t] + spec_dev_neg[t] for t in range(H)) * dt_h / 1000.0
            prob += spec_total <= effective_budget
        # multiplier < 0 → constraint wordt niet opgelegd (volledig vrij)

        # Objective
        obj_terms = []
        eps_penalty = 1.0 / 1000.0  # 1 €/MWh anti-fake-volume (al aanwezig in v1.5 BSP)
        for t in range(H):
            prijs_dam_afn = (spot_eur_mwh[t] + markup_per_mwh) / 1000.0
            prijs_dam_inj = (spot_eur_mwh[t] - markdown_per_mwh) / 1000.0
            prijs_imb = imb_eur_mwh[t] / 1000.0
            belastingen_per_kwh = (gsc + wkk + vergroening + _vol_afn + _tou_t(contract, t)) / 1000.0   # v1.16.0: + volume-kosten afname; v1.32.0: + TOU

            obj_terms.append(prijs_dam_afn * nom_afn[t] * dt_h)
            obj_terms.append(-prijs_dam_inj * nom_inj[t] * dt_h)
            obj_terms.append((_vol_inj / 1000.0) * grid_out[t] * dt_h)   # v1.16.0: proportioneel injectietarief
            obj_terms.append(prijs_imb * (grid_in[t] - nom_afn[t]) * dt_h)
            obj_terms.append(-prijs_imb * (grid_out[t] - nom_inj[t]) * dt_h)
            obj_terms.append(belastingen_per_kwh * grid_in[t] * dt_h)
            obj_terms.append(cyclus_kost_eur_per_kwh * p_dis[t] * dt_h)
            obj_terms.append(pen_afname_zacht * over_afn_zacht[t])
            obj_terms.append(pen_injectie_zacht * over_inj_zacht[t])
            obj_terms.append(eps_penalty * (grid_in[t] + grid_out[t]) * dt_h)

        prob += pulp.lpSum(obj_terms)

        solver = pulp.PULP_CBC_CMD(msg=0, timeLimit=15)
        status = prob.solve(solver)
        status_str = pulp.LpStatus[status]

        # Extract values (zelfs als niet-optimal, voor inspectie)
        nom_afn_vals = [pulp.value(v) or 0.0 for v in nom_afn]
        nom_inj_vals = [pulp.value(v) or 0.0 for v in nom_inj]
        pv_curt_vals = [pulp.value(v) or 0.0 for v in pv_curt]
        p_ch_vals = [max(0.0, pulp.value(v) or 0.0) for v in p_ch]
        p_dis_vals = [max(0.0, pulp.value(v) or 0.0) for v in p_dis]
        grid_in_vals = [pulp.value(v) or 0.0 for v in grid_in]
        grid_out_vals = [pulp.value(v) or 0.0 for v in grid_out]
        soc_vals = [pulp.value(v) or 0.0 for v in soc]
        oaz_vals = [pulp.value(v) or 0.0 for v in over_afn_zacht]
        oiz_vals = [pulp.value(v) or 0.0 for v in over_inj_zacht]

        return status_str, {
            'p_ch': p_ch_vals, 'p_dis': p_dis_vals,
            'grid_in': grid_in_vals, 'grid_out': grid_out_vals,
            'soc': soc_vals,
            'nom_afn': nom_afn_vals, 'nom_inj': nom_inj_vals,
            'pv_curt': pv_curt_vals,
            'oaz': oaz_vals, 'oiz': oiz_vals,
        }

    # ── Retry-ladder ──
    # Niveau 0: normale spec_budget (×1)
    status_str, r = _build_and_solve_bsp(1.0, 'n0')
    retry_level = 0

    if status_str != 'Optimal':
        log.warning(f"BSP-LP niveau 0 non-optimal ({status_str}) — retry niveau 1 (spec_budget × 10)")
        status_str, r = _build_and_solve_bsp(10.0, 'n1')
        retry_level = 1
        if status_str != 'Optimal':
            log.warning(f"BSP-LP niveau 1 non-optimal ({status_str}) — retry niveau 2 (spec_budget verwijderd)")
            status_str, r = _build_and_solve_bsp(-1.0, 'n2')
            retry_level = 2
            if status_str != 'Optimal':
                # Niveau 3: dag wordt overgeslagen. GEEN passieve fallback
                # (design beslissing 4.3 — Fluctus zou op zo'n moment ook geen
                # BSP-flex toepassen, dus business-case mag dit niet vermooien).
                log.warning(
                    f"BSP-LP niveau 2 nog steeds non-optimal ({status_str}) — dag wordt overgeslagen "
                    f"(grid_in/out/p_ch/p_dis = 0 voor 96 kwartieren)"
                )
                retry_level = 3
                # Vul lege arrays
                _zeros = [0.0] * H
                r = {
                    'p_ch': list(_zeros), 'p_dis': list(_zeros),
                    'grid_in': list(_zeros), 'grid_out': list(_zeros),
                    'soc': [soc_start_kwh] * (H + 1),  # SoC blijft constant
                    'nom_afn': list(_zeros), 'nom_inj': list(_zeros),
                    'pv_curt': list(_zeros),
                    'oaz': list(_zeros), 'oiz': list(_zeros),
                }

    # Extract uit dict (helper) naar locals
    p_ch_vals = r['p_ch']
    p_dis_vals = r['p_dis']
    grid_in_vals = r['grid_in']
    grid_out_vals = r['grid_out']
    soc_vals = r['soc']
    nom_afn_vals = r['nom_afn']
    nom_inj_vals = r['nom_inj']
    pv_curt_vals = r['pv_curt']
    oaz_vals = r['oaz']
    oiz_vals = r['oiz']

    # v1.6 post-solve clip (laatste defensie tegen CBC bound-violations bij
    # Optimal-status — zou normaal niet meer voorkomen na verwijdering van
    # tegenstrijdige hard-soft bounds, maar als zekerheid):
    _tol = 0.01
    if grid_in_vals and max(grid_in_vals) > max_afname_hard + _tol:
        log.warning(
            f"BSP grid_in bound-violation: max={max(grid_in_vals):.2f} > cap={max_afname_hard:.2f} — clip toegepast"
        )
        grid_in_vals = [min(v, max_afname_hard) for v in grid_in_vals]
    if grid_out_vals and max(grid_out_vals) > max_injectie_hard + _tol:
        log.warning(
            f"BSP grid_out bound-violation: max={max(grid_out_vals):.2f} > cap={max_injectie_hard:.2f} — clip toegepast"
        )
        grid_out_vals = [min(v, max_injectie_hard) for v in grid_out_vals]
    if p_ch_vals and max(p_ch_vals) > kw_batt + _tol:
        log.warning(f"BSP p_ch bound-violation: max={max(p_ch_vals):.2f} > cap={kw_batt:.2f} — clip toegepast")
        p_ch_vals = [min(v, kw_batt) for v in p_ch_vals]
    if p_dis_vals and max(p_dis_vals) > kw_batt + _tol:
        log.warning(f"BSP p_dis bound-violation: max={max(p_dis_vals):.2f} > cap={kw_batt:.2f} — clip toegepast")
        p_dis_vals = [min(v, kw_batt) for v in p_dis_vals]

    dev_net_vals = [(grid_in_vals[t] - nom_afn_vals[t]) - (grid_out_vals[t] - nom_inj_vals[t]) for t in range(H)]

    nom_revenue = sum(
        (spot_eur_mwh[t] + markup_per_mwh) / 1000.0 * nom_afn_vals[t] * dt_h -
        (spot_eur_mwh[t] - markdown_per_mwh) / 1000.0 * nom_inj_vals[t] * dt_h
        for t in range(H)
    )

    # Label voor diagnostics
    lp_status_label = (
        'Optimal' if retry_level == 0 else
        'retry1_optimal' if retry_level == 1 else
        'retry2_optimal' if retry_level == 2 else
        'verloren'
    )

    return {
        'p_charge': p_ch_vals,
        'p_discharge': p_dis_vals,
        'grid_in': grid_in_vals,
        'grid_out': grid_out_vals,
        'soc': soc_vals,
        'over_afn_zacht': oaz_vals,
        'over_inj_zacht': oiz_vals,
        # v1.6: over_*_hard zijn vervallen, leveren 0-arrays voor backwards-compat
        'over_afn_hard': [0.0] * H,
        'over_inj_hard': [0.0] * H,
        # BSP-specifiek
        'nom_dam_kw': list(nom_net),
        'nom_eff_afn_kw': nom_afn_vals,
        'nom_eff_inj_kw': nom_inj_vals,
        'dev_kw': dev_net_vals,
        'pv_curtailed_kw': pv_curt_vals,
        'nom_revenue_eur': nom_revenue,
        # v1.6 diagnostics
        'lp_status': lp_status_label,
        'retry_level': retry_level,
    }


# =============================================================================
# BSP-LP PER KALENDERMAAND (v1.7 sessie 7 — Strategie A: Groep B in objective)
# =============================================================================

def lp_dispatch_month_bsp(
    consumption_kw: list,         # H kwartieren — H = n_dagen × 96 voor één maand
    pv_kw: list,                  # H kwartieren
    spot_eur_mwh: list,           # H kwartieren
    imb_eur_mwh: list,            # H kwartieren
    soc_start_kwh: float,
    batterij: dict,
    aansluiting: dict,
    contract: dict,
    cyclus_kost_eur_per_kwh: float,
    paper_capture_rate: float,    # bv 0.018 (1.8%) × forecast_modus_multiplier
    pv_curtailment_allowed: bool,
    netbeheer_tarieven: dict,     # v1.7: nodig voor monthly_peak-kost in objective
    consumption_forecast_kw: list = None,
    pv_forecast_kw: list = None,
    ev_load_kw: list = None,      # v1.11.3: EV-deel van de last → tekort-slack (nooit infeasible/verloren)
    dc_bus_kw: list = None,       # v1.34.0: DC-gekoppelde lader
) -> dict:
    """
    Maand-niveau BSP-LP. Refactor v1.7 van lp_dispatch_day_bsp.
    Voegt monthly_peak-variabele + Groep B/D capaciteit-kost toe aan objective.

    Werking:
      H = n_dagen × 96 (bv 31 × 96 = 2976 voor juli)
      n_dagen = H // 96

    Constraints (per kwartier t in [0, H)):
      grid_in[t] - grid_out[t] + p_dis[t] - p_ch[t] + (pv[t] - pv_curt[t])
          = consumption[t]
      soc[t+1] = soc[t] + eta·p_ch[t]·dt - (1/eta)·p_dis[t]·dt
      monthly_peak >= grid_in[t]   # ← NIEUW v1.7
      over_afn_zacht[t] >= grid_in[t] - max_afname_zacht
      over_inj_zacht[t] >= grid_out[t] - max_injectie_zacht
      p_ch[t] + p_dis[t] <= kw_batt
      (nom_afn[t] - nom_inj[t]) - (forecast_afn[t] - forecast_inj[t])
          = spec_dev_pos[t] - spec_dev_neg[t]
      Per dag d: sum_{t in dag d} (spec_dev_pos[t] + spec_dev_neg[t]) * dt / 1000
          <= paper_capture_rate × volume_dag_d_MWh

    Objective (samenvattend):
      DAM-tak op nominatie + IMB-tak op deviation + belastingen op fysiek volume
      + cyclus_kost × p_dis + zachte penalties + eps_penalty × volume
      + monthly_peak × c_per_maand    # ← NIEUW v1.7
      waar c_per_maand = tar_maandpiek_B/12 + tar_tr_maandpiek_D
                       + tar_jaarpiek_B/12 + tar_tr_beschikb_D/12

    Retry-ladder bij niet-Optimal:
      Niveau 0 (multiplier 1.0)  → Niveau 1 (×10) → Niveau 2 (geen budget)
      → Niveau 3 (v1.8 PRIORITEIT haalbaarheid: HAALBAAR dispatch met gesoftende
         fysieke aansluitings-caps + zware penalty; de last wordt ALTIJD bediend,
         eventuele overschrijding staat in over_afn_hard/over_inj_hard)
      → Niveau 4 (noodval, zou niet mogen: maand verloren, grid_in/out = 0).

    Returns dict:
      - p_charge[H], p_discharge[H], grid_in[H], grid_out[H], soc[H+1]
      - over_afn_zacht[H], over_inj_zacht[H]
      - over_afn_hard[H], over_inj_hard[H] (> 0 enkel in feasibility-modus niveau 3)
      - nom_dam_kw[H] (= consumption - pv, op forecast),
        nom_eff_afn_kw[H], nom_eff_inj_kw[H], dev_kw[H]
      - pv_curtailed_kw[H]
      - nom_revenue_eur (float)
      - lp_status ('Optimal'/'retry1_optimal'/'retry2_optimal'/'feasibility'/'verloren')
      - retry_level (0/1/2/3/4)
      - monthly_peak_kw (float) — gerealiseerde maandpiek-afname uit LP
    """
    H = len(consumption_kw)
    if H % 96 != 0:
        log.error(f"lp_dispatch_month_bsp: H={H} niet deelbaar door 96, valt terug op dag-modulo.")
    n_dagen = max(1, H // 96)
    dt_h = 0.25

    kw_batt = batterij['kw']
    kwh_batt = batterij['kwh']
    dod = batterij['dod_pct'] / 100.0 if batterij['dod_pct'] > 1.5 else batterij['dod_pct']
    rte = batterij['rte_pct'] / 100.0 if batterij['rte_pct'] > 1.5 else batterij['rte_pct']
    eta = math.sqrt(rte)

    soc_min = 0.0
    soc_max = kwh_batt * dod

    # Aansluiting-bounds (v1.6: hard via LpVariable upper bound, zacht via
    # penalty op over_zacht; geen over_hard meer, zie RCA defect 3).
    tar_afname_kw = aansluiting.get('tarief_overschrijding_afname_eur_per_kw_jaar', 62.47)
    tar_injectie_kw = aansluiting.get('tarief_overschrijding_injectie_eur_per_kw_jaar', 1.0)
    pen_afname_zacht = tar_afname_kw / 12.0
    pen_injectie_zacht = tar_injectie_kw / 12.0

    max_afname_zacht = aansluiting.get('max_afname_kw_zacht', 1e9)
    max_afname_hard = aansluiting.get('max_afname_kw_hard', 1e9)
    max_injectie_zacht = aansluiting.get('max_injectie_kw_zacht', 1e9)
    max_injectie_hard = aansluiting.get('max_injectie_kw_hard', 1e9)

    injectie_toegelaten = contract.get('injectie_toegelaten', True)
    if not injectie_toegelaten:
        max_injectie_zacht = 0.0
        max_injectie_hard = 0.0

    # v1.7: Groep B + D capaciteit-tarieven uit netbeheer.tarieven.
    # Per-maand "marginale" kost voor 1 kW extra in monthly_peak[m]:
    #   - Groep B maandpiek: gem(maandpieken) × tar_maandpiek_B  → per maand: × /12
    #   - Groep D transport-maandpiek: sum(maandpieken) × tar_tr_maandpiek_D  → × 1
    #   - Groep B toegangsvermogen: max(maandpieken) × tar_jaarpiek_B
    #       Benadering uniform-spreid (alsof elke maand met kans 1/12 de jaarpiek
    #       wordt): per maand × /12. Dit is een onderschatting voor de echte
    #       jaarpiek-maand maar geeft LP een consistente prikkel om ALLE
    #       maandpieken te shaven (= robuust). Single-pass jaar-LP zou exacter
    #       zijn maar te zwaar voor CBC; iterative shadow-price komt in v1.8+.
    #   - Groep D beschikbaar vermogen: toegangsvermogen × tar_tr_beschikb_D
    #       Idem benadering uniform-spreid: per maand × /12.
    _tar_maandpiek_B    = (netbeheer_tarieven or {}).get('maandpiek_eur_kw_jaar', 0.0)
    _tar_tr_maandpiek_D = (netbeheer_tarieven or {}).get('transport_maandpiek_eur_kw_mnd', 0.0)
    # v1.8.3: enkel de op GEREALISEERDE piek gefactureerde capaciteitstermen
    # (maandpiek B + transport-maandpiek D) sturen de piekshaving-prikkel.
    # Toegangsvermogen (B) en beschikbaar vermogen (D) zijn nu SUNK (op contract,
    # zie bereken_jaarfactuur v1.8.3) → géén marginale piekkost meer, dus NIET
    # meer in c_per_maand_kw. Zo shaaft de LP de piek enkel waar dat écht bespaart
    # en gebruikt ze de reeds-betaalde kop-ruimte (tot contract) vrij voor arbitrage.
    c_per_maand_kw = (
        _tar_maandpiek_B / 12.0
        + _tar_tr_maandpiek_D
    )

    jaarverbruik_voor_pricing = contract.get('jaarverbruik_mwh', 0.0)
    if not jaarverbruik_voor_pricing:
        jaarverbruik_voor_pricing = sum(consumption_kw) * 0.25 * 365 / (n_dagen if n_dagen else 1) / 1000.0
    pricing = resolve_contract_pricing(contract, jaarverbruik_voor_pricing)

    markup_per_mwh = pricing['markup_dam']
    markdown_per_mwh = pricing['markdown_dam']
    vergroening = pricing['vergroening']
    gsc = pricing['gsc']
    _vol_afn = float(contract.get('_lp_vol_afn', 0.0) or 0.0)   # v1.16.0
    _vol_inj = float(contract.get('_lp_vol_inj', 0.0) or 0.0)
    wkk = pricing['wkk']

    # Nominatie = forecast-met-ruis (referentie voor speculation budget)
    cons_for_nom = consumption_forecast_kw if consumption_forecast_kw is not None else consumption_kw
    pv_for_nom = pv_forecast_kw if pv_forecast_kw is not None else pv_kw
    forecast_afn = [max(cons_for_nom[t] - pv_for_nom[t], 0) for t in range(H)]
    forecast_inj = [max(pv_for_nom[t] - cons_for_nom[t], 0) for t in range(H)]
    nom_net = [cons_for_nom[t] - pv_for_nom[t] for t in range(H)]

    # Per-dag papier-budget (in MWh, gebaseerd op werkelijk dagvolume).
    # Anti-regressie t.o.v. v1.6: ZELFDE per-dag budget-mechanisme behouden.
    daily_paper_budget_mwh = []
    for d in range(n_dagen):
        i0 = d * 96
        i1 = min(i0 + 96, H)
        vol_mwh = sum(consumption_kw[i0:i1]) * 0.25 / 1000.0
        daily_paper_budget_mwh.append(paper_capture_rate * vol_mwh)

    # v1.11.3 (Johan 16-08): EV-deel van de last, als bovengrens voor de tekort-slack.
    # Zonder ev_load_kw (bv. IMBY/ijk-runs) blijft alles op 0 → identiek aan v1.11.2-gedrag.
    _ev_ub_month = [(ev_load_kw[t] if (ev_load_kw and t < len(ev_load_kw)) else 0.0) for t in range(H)]

    def _build_and_solve_month(spec_budget_multiplier: float, label: str,
                               feasibility_only: bool = False):
        """
        v1.7 retry-helper: bouwt en solveert het maand-niveau BSP-LP.
        multiplier=1.0  → normale spec_budget (niveau 0)
        multiplier=10.0 → relaxed spec_budget (niveau 1)
        multiplier=-1   → spec_budget volledig verwijderd (niveau 2)

        v1.8 NIEUW — feasibility_only (niveau 3):
          Prioriteit Johan: EERST voldoen aan bestaand verbruik + laden, DAN
          optimaliseren (modus 2), DAN onbalans (modus 3). Als het BSP-LP zelfs
          zonder spec-budget infeasible blijft (bv. krappe aansluiting + laadplein
          waar de batterij de laadpiek energetisch niet kan dragen), lossen we
          NIET meer op met een verloren maand (grid_in/out=0 → €0, onzin). We
          softenen de FYSIEKE aansluitingslimieten (grid_in/out) met zware
          penalty, zodat het LP ALTIJD een haalbaar dispatch vindt dat de last
          bedient. Overschrijding wordt geregistreerd als over_afn_hard/
          over_inj_hard en gaat als waarschuwing naar de gebruiker.
        """
        prob = pulp.LpProblem(f'battery_dispatch_month_bsp_{label}', pulp.LpMinimize)

        # v1.8: in feasibility-modus zijn de fysieke caps zacht (big-M bound +
        # penalty), zodat de last altijd bediend kan worden.
        _BIG = 1e9
        _PEN_HARD = 1.0e6      # €/kW zware penalty op overschrijding fysieke cap
        # v1.8.4: normale modus → grid_in ≤ min(contract, natuurlijke lastpiek),
        # zodat de sturing de maandpiek niet opblaast om waarde te oogsten.
        # Feasibility-modus → big-M (last moet bediend, overschrijding gepenaliseerd).
        _gin_ub = _BIG if feasibility_only else _gin_cap_normaal(consumption_kw, pv_kw, max_afname_hard)
        _gout_ub = _BIG if feasibility_only else max_injectie_hard

        p_ch = [pulp.LpVariable(f'pch_{t}', 0, kw_batt) for t in range(H)]
        p_dis = [pulp.LpVariable(f'pdis_{t}', 0, kw_batt) for t in range(H)]
        grid_in = [pulp.LpVariable(f'gin_{t}', 0, _gin_ub) for t in range(H)]
        grid_out = [pulp.LpVariable(f'gout_{t}', 0, _gout_ub) for t in range(H)]
        soc = [pulp.LpVariable(f'soc_{t}', soc_min, soc_max) for t in range(H + 1)]
        over_afn_zacht = [pulp.LpVariable(f'oaz_{t}', 0) for t in range(H)]
        over_inj_zacht = [pulp.LpVariable(f'oiz_{t}', 0) for t in range(H)]
        # v1.8: overschrijding van de FYSIEKE aansluiting (enkel actief/gepenaliseerd
        # in feasibility-modus; anders houdt de harde bound ze op 0).
        over_afn_hard = [pulp.LpVariable(f'oah_{t}', 0) for t in range(H)]
        over_inj_hard = [pulp.LpVariable(f'oih_{t}', 0) for t in range(H)]
        # v1.11.3: EV-tekort-slack — het deel van de (grid-first gekapte) EV-last dat zelfs mét
        # batterij niet binnen de transfo past valt weg als tekort i.p.v. de maand infeasible/verloren
        # te maken. Zware straf (1000 €/MWh) in de objective → enkel als laatste redmiddel.
        ev_tekort = [pulp.LpVariable(f'evt_{t}', 0, max(0.0, _ev_ub_month[t])) for t in range(H)]
        # v1.34.0: DC-gekoppelde lader — vaste last op de DC-bus (uit de laadtoestand), met tekort-slack (nooit infeasible)
        _dcb = [ (max(0.0, float(dc_bus_kw[t])) if (dc_bus_kw and t < len(dc_bus_kw)) else 0.0) for t in range(H) ]
        _dcm = [pulp.LpVariable(f'dcm_{t}', 0, _dcb[t]) for t in range(H)] if any(x > 0 for x in _dcb) else None

        # v1.7 NIEUW: monthly_peak — één unieke variabele over de hele maand,
        # bound door grid_in[t] voor alle t. LP minimiseert (cost term in objective),
        # dus zal automatisch = max(grid_in[t]) worden in optimum.
        monthly_peak = pulp.LpVariable('monthly_peak', 0, _gin_ub)

        if pv_curtailment_allowed:
            pv_curt = [pulp.LpVariable(f'pvc_{t}', 0, max(pv_kw[t], 0)) for t in range(H)]
        else:
            pv_curt = [pulp.LpVariable(f'pvc_{t}', 0, 0) for t in range(H)]

        # Nominatie met fysieke richting-constraint per kwartier.
        # v1.8.7 (bug-fix): de DAM-nominatie is een papierpositie begrensd door de
        # FYSIEKE aansluiting — NOOIT de big-M van de feasibility-modus. Anders kon
        # de BSP-papierhandel in feasibility-modus (spec_budget verwijderd + nom-
        # bound 1e9) onbegrensd 'winst' genereren → absurde factuur (miljarden).
        # v1.14.3 (2026-09-30, Johan/onbalans-RCA): de bovengrens moet de FORECAST-
        # positie ALTIJD kunnen dekken. Bleef ze op max_afname_hard, dan kan nom_afn
        # de forecast-piek niet halen zodra de fysieke lastpiek boven de aansluiting
        # uitkomt (forecast_afn > max_afname_hard, bv. Gerresheimer: piek 10.765 kW >
        # 9.200 kW contract). De per-dag paper-budget-constraint (spec_dev = nom −
        # forecast, ≤ 1,8% dagvolume) werd dan INFEASIBLE → élke maand viel terug op
        # de noodval (grid_in=0) → de volledige afname verdween uit de factuur →
        # absurde onbalans-"besparing" (miljoenen). Grens nu = max(fysieke cap,
        # forecast-piek): spec_dev=0 blijft altijd haalbaar (geen noodval meer) en de
        # 1,8%-budgetconstraint houdt de effectieve paper-afwijking nog steeds fysiek
        # verantwoord klein (géén runaway — de winst blijft op de honeste 1,8%-capture).
        _nom_afn_ub = max(max_afname_hard, max(forecast_afn) if forecast_afn else 0.0)
        _nom_inj_ub = max(max_injectie_hard, max(forecast_inj) if forecast_inj else 0.0)
        nom_afn = []
        nom_inj = []
        for t in range(H):
            if forecast_afn[t] > 0:
                nom_afn.append(pulp.LpVariable(f'nafn_{t}', 0, _nom_afn_ub))
                nom_inj.append(pulp.LpVariable(f'ninj_{t}', 0, 0))
            else:
                nom_afn.append(pulp.LpVariable(f'nafn_{t}', 0, 0))
                nom_inj.append(pulp.LpVariable(f'ninj_{t}', 0, _nom_inj_ub))

        spec_dev_pos = [pulp.LpVariable(f'sd_p_{t}', 0) for t in range(H)]
        spec_dev_neg = [pulp.LpVariable(f'sd_n_{t}', 0) for t in range(H)]

        # SoC-startwaarde
        prob += soc[0] == soc_start_kwh

        # Per-kwartier constraints
        for t in range(H):
            prob += grid_in[t] - grid_out[t] + p_dis[t] - p_ch[t] + (pv_kw[t] - pv_curt[t]) + ev_tekort[t] == consumption_kw[t]
            prob += soc[t + 1] == soc[t] + eta * p_ch[t] * dt_h - (1.0 / eta) * p_dis[t] * dt_h - (((1.0 / eta) * (_dcb[t] - _dcm[t]) * dt_h) if _dcm else 0)
            prob += monthly_peak >= grid_in[t]  # v1.7 monthly_peak constraint
            prob += over_afn_zacht[t] >= grid_in[t] - max_afname_zacht
            prob += over_inj_zacht[t] >= grid_out[t] - max_injectie_zacht
            # v1.8: registreer fysieke-cap-overschrijding (enkel > 0 in feasibility-modus)
            prob += over_afn_hard[t] >= grid_in[t] - max_afname_hard
            prob += over_inj_hard[t] >= grid_out[t] - max_injectie_hard
            prob += p_ch[t] + p_dis[t] <= kw_batt
            prob += (nom_afn[t] - nom_inj[t]) - (forecast_afn[t] - forecast_inj[t]) == spec_dev_pos[t] - spec_dev_neg[t]

        # Per-dag spec_dev budget constraint
        if spec_budget_multiplier >= 0:
            for d in range(n_dagen):
                i0 = d * 96
                i1 = min(i0 + 96, H)
                if daily_paper_budget_mwh[d] >= 0:
                    effective_budget = daily_paper_budget_mwh[d] * spec_budget_multiplier
                    daily_spec = pulp.lpSum(spec_dev_pos[t] + spec_dev_neg[t] for t in range(i0, i1)) * dt_h / 1000.0
                    prob += daily_spec <= effective_budget
        # multiplier < 0 → geen spec-budget constraint (volledig vrij)

        # Objective
        obj_terms = []
        eps_penalty = 1.0 / 1000.0  # 1 €/MWh anti-fake-volume

        for t in range(H):
            prijs_dam_afn = (spot_eur_mwh[t] + markup_per_mwh) / 1000.0
            prijs_dam_inj = (spot_eur_mwh[t] - markdown_per_mwh) / 1000.0
            prijs_imb = imb_eur_mwh[t] / 1000.0
            belastingen_per_kwh = (gsc + wkk + vergroening + _vol_afn + _tou_t(contract, t)) / 1000.0   # v1.16.0: + volume-kosten afname; v1.32.0: + TOU

            obj_terms.append(prijs_dam_afn * nom_afn[t] * dt_h)
            obj_terms.append(-prijs_dam_inj * nom_inj[t] * dt_h)
            obj_terms.append((_vol_inj / 1000.0) * grid_out[t] * dt_h)   # v1.16.0: proportioneel injectietarief
            obj_terms.append(prijs_imb * (grid_in[t] - nom_afn[t]) * dt_h)
            obj_terms.append(-prijs_imb * (grid_out[t] - nom_inj[t]) * dt_h)
            obj_terms.append(belastingen_per_kwh * grid_in[t] * dt_h)
            obj_terms.append(cyclus_kost_eur_per_kwh * p_dis[t] * dt_h)
            obj_terms.append(pen_afname_zacht * over_afn_zacht[t])
            obj_terms.append(pen_injectie_zacht * over_inj_zacht[t])
            obj_terms.append(eps_penalty * (grid_in[t] + grid_out[t]) * dt_h)
            # v1.8: in feasibility-modus zware penalty op fysieke-cap-overschrijding,
            # zodat het LP eerst batterij/shift inzet en pas als laatste redmiddel
            # de aansluiting overschrijdt (haalbaarheid gegarandeerd).
            if feasibility_only:
                obj_terms.append(_PEN_HARD * (over_afn_hard[t] + over_inj_hard[t]))

        # v1.8.3: piekshaving-prikkel op de GEREALISEERDE maandpiek, met
        # c_per_maand_kw = enkel de realized-gefactureerde capaciteitstermen
        # (maandpiek B + transport-maandpiek D). Toegangsvermogen/beschikbaar zijn
        # sunk (op contract) en zitten niet meer in c_per_maand_kw → de LP gebruikt
        # de kop-ruimte tot contract vrij voor arbitrage, maar shaaft de piek waar
        # dat de maandpiek-kost verlaagt.
        obj_terms.append(c_per_maand_kw * monthly_peak)
        # v1.11.3: zware straf op EV-tekort — de last wordt maximaal bediend binnen de transfo,
        # het niet-passende EV-deel valt weg als tekort i.p.v. de maand verloren te verklaren.
        obj_terms.append(1000.0 * pulp.lpSum(ev_tekort) * dt_h)
        if _dcm:
            obj_terms.append(1000.0 * pulp.lpSum(_dcm) * dt_h)   # v1.34.0

        prob += pulp.lpSum(obj_terms)

        # Maand-LP is groter dan dag-LP. CBC timeLimit verhogen tot 60s per maand
        # (acceptatie-criterium sessie 7: ≤60s per scenario ⇒ ~5s per maand zou
        # genoeg moeten zijn, 60s is ruime veiligheidsmarge per maand).
        solver = pulp.PULP_CBC_CMD(msg=0, timeLimit=60)
        status = prob.solve(solver)
        status_str = pulp.LpStatus[status]

        # Extract values
        nom_afn_vals = [pulp.value(v) or 0.0 for v in nom_afn]
        nom_inj_vals = [pulp.value(v) or 0.0 for v in nom_inj]
        pv_curt_vals = [pulp.value(v) or 0.0 for v in pv_curt]
        p_ch_vals = [max(0.0, pulp.value(v) or 0.0) for v in p_ch]
        p_dis_vals = [max(0.0, pulp.value(v) or 0.0) for v in p_dis]
        grid_in_vals = [pulp.value(v) or 0.0 for v in grid_in]
        grid_out_vals = [pulp.value(v) or 0.0 for v in grid_out]
        soc_vals = [pulp.value(v) or 0.0 for v in soc]
        oaz_vals = [pulp.value(v) or 0.0 for v in over_afn_zacht]
        oiz_vals = [pulp.value(v) or 0.0 for v in over_inj_zacht]
        oah_vals = [pulp.value(v) or 0.0 for v in over_afn_hard]
        oih_vals = [pulp.value(v) or 0.0 for v in over_inj_hard]
        evt_vals = [max(0.0, pulp.value(v) or 0.0) for v in ev_tekort]   # v1.11.3
        mp_val = pulp.value(monthly_peak) or 0.0

        return status_str, {
            'p_ch': p_ch_vals, 'p_dis': p_dis_vals,
            'grid_in': grid_in_vals, 'grid_out': grid_out_vals,
            'soc': soc_vals,
            'nom_afn': nom_afn_vals, 'nom_inj': nom_inj_vals,
            'pv_curt': pv_curt_vals,
            'oaz': oaz_vals, 'oiz': oiz_vals,
            'oah': oah_vals, 'oih': oih_vals,
            'ev_tekort': evt_vals,   # v1.11.3
            'monthly_peak': mp_val,
        }

    # ── Retry-ladder per maand ──
    status_str, r = _build_and_solve_month(1.0, 'n0')
    retry_level = 0

    if status_str != 'Optimal':
        log.warning(f"Maand-BSP-LP niveau 0 non-optimal ({status_str}) — retry niveau 1 (budget ×1, gekalibreerd)")
        status_str, r = _build_and_solve_month(1.0, 'n1')   # v15.207 (Johan): budget NOOIT ophogen — imbalance-capture blijft op 1,8%
        retry_level = 1
        if status_str != 'Optimal':
            log.warning(f"Maand-BSP-LP niveau 1 non-optimal ({status_str}) — retry niveau 2 (budget ×1, gekalibreerd)")
            status_str, r = _build_and_solve_month(1.0, 'n2')   # v15.207 (Johan): NIET meer -1. multiplier=-1 verwijderde het spec-budget → LP zette nom_afn≈0 → de VOLLEDIGE afname werd aan de imbalanceprijs afgerekend → absurde onbalans-"besparing" (bv. €13,9M op Gerresheimer). Feasibility hoort via de FYSIEKE caps, niet via het losgooien van de financiële paper-capture.
            retry_level = 2
            if status_str != 'Optimal':
                # v1.8 — PRIORITEIT (Johan): eerst voldoen aan bestaand verbruik +
                # laden. NIET meer de maand op 0 zetten (dat gaf €0 = onzin bij
                # krappe aansluiting + laadplein). We solven een HAALBAAR dispatch
                # met gesoftende fysieke caps: het LP bedient altijd de last en
                # zet batterij/shift maximaal in; enkel als laatste redmiddel
                # overschrijdt het de aansluiting (geregistreerd als over_*_hard).
                log.warning(
                    f"Maand-BSP-LP niveau 2 nog steeds non-optimal ({status_str}) — "
                    f"terugval op HAALBAAR dispatch (feasibility-modus, fysieke caps zacht)"
                )
                # v1.8.7: feasibility-solve houdt een (ruim) spec_budget aan i.p.v.
                # het volledig te verwijderen — zo blijft de BSP-papierhandel
                # begrensd, ook wanneer de fysieke caps gesoftend zijn.
                status_str, r = _build_and_solve_month(1.0, 'n3', feasibility_only=True)   # v15.207 (Johan): feasibility ENKEL via zachte fysieke caps (big-M grid_in/out), maar het spec-budget blijft op de gekalibreerde ×1 (1,8%) — de financiële imbalance-capture wordt nooit losgelaten. Zo kan de onbalans-boeking nooit boven de realistisch oogstbare flex (batterij-doorzet + PV-curtail/injectie) uitkomen.
                retry_level = 3
                if status_str != 'Optimal':
                    # Zou niet mogen gebeuren (big-M maakt het altijd haalbaar).
                    # Absolute noodval: constante SoC, geen dispatch.
                    log.error(
                        f"Maand-BSP-LP feasibility-modus ONVERWACHT non-optimal ({status_str}) — "
                        f"noodval: maand overgeslagen ({H} kwartieren op 0)"
                    )
                    retry_level = 4
                    _zeros = [0.0] * H
                    r = {
                        'p_ch': list(_zeros), 'p_dis': list(_zeros),
                        'grid_in': list(_zeros), 'grid_out': list(_zeros),
                        'soc': [soc_start_kwh] * (H + 1),
                        'nom_afn': list(_zeros), 'nom_inj': list(_zeros),
                        'pv_curt': list(_zeros),
                        'oaz': list(_zeros), 'oiz': list(_zeros),
                        'oah': list(_zeros), 'oih': list(_zeros),
                        'ev_tekort': list(_zeros),   # v1.11.3
                        'monthly_peak': 0.0,
                    }

    # Extract uit dict
    p_ch_vals = r['p_ch']
    p_dis_vals = r['p_dis']
    grid_in_vals = r['grid_in']
    grid_out_vals = r['grid_out']
    soc_vals = r['soc']
    nom_afn_vals = r['nom_afn']
    nom_inj_vals = r['nom_inj']
    pv_curt_vals = r['pv_curt']
    oaz_vals = r['oaz']
    oiz_vals = r['oiz']
    oah_vals = r.get('oah', [0.0] * H)
    oih_vals = r.get('oih', [0.0] * H)
    ev_tekort_vals = r.get('ev_tekort', [0.0] * H)   # v1.11.3
    monthly_peak_kw = r['monthly_peak']

    # v1.6 post-solve clip (defensieve clip, identiek aan dag-versie).
    # v1.8: NIET clippen in feasibility-modus (retry_level == 3) — daar
    # OVERSCHRIJDT grid_in bewust de fysieke cap om de last te bedienen;
    # clippen zou de energiebalans breken. De overschrijding zit in oah/oih.
    _tol = 0.01
    if retry_level < 3 and grid_in_vals and max(grid_in_vals) > max_afname_hard + _tol:
        log.warning(
            f"Maand-BSP grid_in bound-violation: max={max(grid_in_vals):.2f} > cap={max_afname_hard:.2f} — clip toegepast"
        )
        grid_in_vals = [min(v, max_afname_hard) for v in grid_in_vals]
    if retry_level < 3 and grid_out_vals and max(grid_out_vals) > max_injectie_hard + _tol:
        log.warning(
            f"Maand-BSP grid_out bound-violation: max={max(grid_out_vals):.2f} > cap={max_injectie_hard:.2f} — clip toegepast"
        )
        grid_out_vals = [min(v, max_injectie_hard) for v in grid_out_vals]
    if p_ch_vals and max(p_ch_vals) > kw_batt + _tol:
        log.warning(f"Maand-BSP p_ch bound-violation: max={max(p_ch_vals):.2f} > cap={kw_batt:.2f} — clip toegepast")
        p_ch_vals = [min(v, kw_batt) for v in p_ch_vals]
    if p_dis_vals and max(p_dis_vals) > kw_batt + _tol:
        log.warning(f"Maand-BSP p_dis bound-violation: max={max(p_dis_vals):.2f} > cap={kw_batt:.2f} — clip toegepast")
        p_dis_vals = [min(v, kw_batt) for v in p_dis_vals]

    dev_net_vals = [(grid_in_vals[t] - nom_afn_vals[t]) - (grid_out_vals[t] - nom_inj_vals[t]) for t in range(H)]

    nom_revenue = sum(
        (spot_eur_mwh[t] + markup_per_mwh) / 1000.0 * nom_afn_vals[t] * dt_h -
        (spot_eur_mwh[t] - markdown_per_mwh) / 1000.0 * nom_inj_vals[t] * dt_h
        for t in range(H)
    )

    lp_status_label = (
        'Optimal' if retry_level == 0 else
        'retry1_optimal' if retry_level == 1 else
        'retry2_optimal' if retry_level == 2 else
        'feasibility' if retry_level == 3 else
        'verloren'
    )

    return {
        'p_charge': p_ch_vals,
        'p_discharge': p_dis_vals,
        'grid_in': grid_in_vals,
        'grid_out': grid_out_vals,
        'soc': soc_vals,
        'over_afn_zacht': oaz_vals,
        'over_inj_zacht': oiz_vals,
        # v1.8: over_*_hard = fysieke-cap-overschrijding (> 0 enkel in feasibility-modus)
        'over_afn_hard': oah_vals,
        'over_inj_hard': oih_vals,
        # BSP-specifiek
        'nom_dam_kw': list(nom_net),
        'nom_eff_afn_kw': nom_afn_vals,
        'nom_eff_inj_kw': nom_inj_vals,
        'dev_kw': dev_net_vals,
        'pv_curtailed_kw': pv_curt_vals,
        'nom_revenue_eur': nom_revenue,
        # Diagnostics
        'lp_status': lp_status_label,
        'retry_level': retry_level,
        # v1.7 NIEUW
        'monthly_peak_kw': monthly_peak_kw,
        'n_dagen': n_dagen,
        # v1.11.3: totaal weggevallen EV-last (km-tekort in de onbalans-variant)
        'ev_tekort_kwh': sum(ev_tekort_vals) * dt_h,
    }


# =============================================================================
# JAARFACTUUR (volgens Facturatielogica.xlsx)
# =============================================================================

def bereken_jaarfactuur(
    grid_in_kw: list,              # N kwartieren — fysiek werkelijk afgenomen
    grid_out_kw: list,             # N kwartieren — fysiek werkelijk geïnjecteerd
    spot_eur_mwh: list,            # N kwartieren (werkelijk, niet forecast)
    imb_eur_mwh: list,             # N kwartieren (werkelijk, alleen relevant voor passthrough)
    timestamps: list,              # list[datetime], N kwartieren
    contract: dict,
    netbeheer: dict,
    n_maanden: int = 12,
    nom_afn_kw_all: list = None,   # v1.4 BSP: genomineerde afname (None=passive default)
    nom_inj_kw_all: list = None,   # v1.4 BSP: genomineerde injectie
    effectief_jaarverbruik_voor_pricing: float = None,  # v1.5 sessie 4
    aansluiting: dict = None,      # v1.6 sessie 6: voor twee-bucket Groep B
    ref_grid_in_kw: list = None,   # v1.15.0: passieve afname ZONDER batterij (piek-realisatie)
    piek_realisatie: float = None, # v1.15.0: aandeel van de LP-piekverlaging dat gefactureerd wordt (0..1)
) -> dict:
    """
    Bereken jaarfactuur volgens groepen A-E.
    
    BSP-uitbreiding (v1.4):
    - Als nom_afn_kw_all en nom_inj_kw_all zijn gegeven, splits de DAM/IMB-tak:
        DAM-tak rekent op nominatie (nom_afn × DAM, nom_inj × DAM)
        IMB-tak rekent op deviation (grid_in - nom_afn) × IMB
        Belastingen (gsc/wkk/vergr) op fysiek volume (grid_in)
    - Als ze None zijn → passive gedrag (alle volume via DAM zoals voorheen)
    
    Specifieke-periode uitbreiding (v1.5 sessie 4):
    - n_maanden: aantal kalendermaanden in de simulatieperiode (voor prorata
      van vaste-kost componenten). Default 12 = volledig jaar = identiek
      aan v1.4 gedrag.
    - effectief_jaarverbruik_voor_pricing: bij type="specifiek" wordt dit
      meegegeven als het GEPROJECTEERDE jaarverbruik (=periode_volume /
      profielfractie). Het wordt gebruikt voor:
        (a) Enwyse-staffel-tier-keuze in resolve_contract_pricing
        (b) Accijnzen-staffel-keuze
      Het BEDRAG van energie/MWh-componenten en accijnzen blijft op het
      werkelijke periode-volume gebaseerd; alleen de TARIEF-KEUZE schakelt
      naar het projecteerde jaarniveau.
      Bij None (default): tier en accijnzen op periode-volume = v1.4 gedrag.

    Aansluiting-uitbreiding (v1.6 sessie 6):
    - aansluiting: optioneel dict met max_afname_kw_hard. Wanneer meegegeven
      wordt Groep B maandpiek opgesplitst in twee buckets:
        gem_binnen = gem(min(maandpiek, cap)) × tarief_maandpiek
        gem_over   = gem(max(0, maandpiek - cap)) × tarief_overschrijding
      Dit modelleert het Belgische tarief correct bij scenarios waar de
      maandpiek de aansluiting overschrijdt (kan in v1.6 nog gebeuren wanneer
      profielpiek > contractueel aansluitvermogen en geen BESS).
      Bij None (default): v1.5-gedrag behouden (overschrijding ten opzichte
      van jaar-toegangsvermogen).
    
    v1.6 OUTPUT-WIJZIGING:
    - jaarpiek_afname_kw is nu = max(maandpieken_afname) (was: winter-piek).
    - jaarpiek_injectie_kw nieuw = max(maandpieken_injectie).
    - toegangsvermogen_kw blijft alias voor jaarpiek_afname_kw (backwards-compat).
    - winterpiek_afname_kw nieuw veld bewaart de v1.5-semantiek (nov-mrt piek
      gebruikt voor Elia transport-jaarpiek). De Elia-transportkost wordt
      INTERN nog steeds berekend op de winter-piek, dus geen factuur-impact.
    
    Returns: dict met groepen en totaal.
    """
    N = len(grid_in_kw)
    dt_h = 0.25
    
    # BSP-modus actief? (= nominatie-arrays gegeven)
    bsp_modus = (nom_afn_kw_all is not None) and (nom_inj_kw_all is not None)
    
    # Default: nominatie = werkelijk volume (passive equivalence)
    if not bsp_modus:
        nom_afn_kw_all = list(grid_in_kw)
        nom_inj_kw_all = list(grid_out_kw)

    tarieven = netbeheer['tarieven']
    spanning = netbeheer['spanning']  # 'MS' of 'LS'

    # v1.5 sessie 4: prorata-factor voor vaste-kost componenten.
    # Bij n_maanden=12 (default): factor=1.0, IDENTIEK aan v1.4 gedrag.
    # Bij type="specifiek" wordt caller geacht n_maanden te zetten op het
    # aantal kalendermaanden in [van, tot) — bv. 1 voor jan-only.
    prorata_factor = n_maanden / 12.0

    # Fysiek (werkelijk) volume in kWh
    afname_kwh_per_kwartier = [grid_in_kw[i] * dt_h for i in range(N)]
    injectie_kwh_per_kwartier = [grid_out_kw[i] * dt_h for i in range(N)]
    totaal_afname_mwh = sum(afname_kwh_per_kwartier) / 1000.0
    totaal_injectie_mwh = sum(injectie_kwh_per_kwartier) / 1000.0
    
    # Nominatie-volume in kWh (= grid in passive, ander in BSP)
    nom_afn_kwh_per_kwartier = [nom_afn_kw_all[i] * dt_h for i in range(N)]
    nom_inj_kwh_per_kwartier = [nom_inj_kw_all[i] * dt_h for i in range(N)]
    totaal_nom_afn_mwh = sum(nom_afn_kwh_per_kwartier) / 1000.0
    totaal_nom_inj_mwh = sum(nom_inj_kwh_per_kwartier) / 1000.0
    
    # Deviation per kwartier (positief = extra afname / minder injectie t.o.v. nominatie)
    # afname_dev_kw[t] = grid_in[t] - nom_afn[t]  (kan + of -)
    # injectie_dev_kw[t] = grid_out[t] - nom_inj[t] (kan + of -)
    afname_dev_kw = [grid_in_kw[i] - nom_afn_kw_all[i] for i in range(N)]
    injectie_dev_kw = [grid_out_kw[i] - nom_inj_kw_all[i] for i in range(N)]

    # Maandindexering
    maand_kw_afname = [[] for _ in range(12)]
    maand_kw_injectie = [[] for _ in range(12)]
    maand_mwh_afname = [0.0] * 12
    maand_mwh_injectie = [0.0] * 12
    for i, ts in enumerate(timestamps):
        m = ts.month - 1
        maand_kw_afname[m].append(grid_in_kw[i])
        maand_kw_injectie[m].append(grid_out_kw[i])
        maand_mwh_afname[m] += afname_kwh_per_kwartier[i] / 1000.0
        maand_mwh_injectie[m] += injectie_kwh_per_kwartier[i] / 1000.0

    # Maandpieken (kW, ceil)
    maandpieken_afname = [math.ceil(max(m)) if m else 0 for m in maand_kw_afname]
    maandpieken_injectie = [math.ceil(max(m)) if m else 0 for m in maand_kw_injectie]
    # v1.15.0: realistische piekafvlakking — enkel een deel (piek_realisatie) van de LP-piekverlaging t.o.v. de
    #   passieve piek zonder batterij wordt gefactureerd. LP-piek boven de referentie → ongewijzigd.
    maandpieken_afname_lp = list(maandpieken_afname)
    _piek_real_toegepast = False
    if (ref_grid_in_kw is not None and piek_realisatie is not None
            and 0.0 <= float(piek_realisatie) < 1.0 and len(ref_grid_in_kw) == N):
        _f = float(piek_realisatie)
        _maand_ref = [[] for _ in range(12)]
        for i, ts in enumerate(timestamps):
            _maand_ref[ts.month - 1].append(ref_grid_in_kw[i])
        _ref_pk = [math.ceil(max(m)) if m else 0 for m in _maand_ref]
        _nieuw = []
        for _p, _r in zip(maandpieken_afname, _ref_pk):
            if _r > _p:
                _nieuw.append(int(math.ceil(_r - _f * (_r - _p))))
            else:
                _nieuw.append(_p)
        # v1.21.0 (Johan 27-10): de AANSLUITING is een harde grens die het EMS afdwingt (max_afname_kw_hard, na een eventuele
        #   auto-verhoging). De piek-realisatie (voorspelfouten) speelt enkel ONDER die grens: de gefactureerde maandpiek komt
        #   nooit boven max(LP-piek, aansluiting). Zo toont het rapport dat een aansluiting die de sturing respecteert (bv.
        #   55 kVA bij Jos Schreurs) effectief volstaat, i.p.v. een fictieve 67 kW.
        try:
            _hard = float((aansluiting or {}).get('max_afname_kw_hard') or 0.0)
        except (TypeError, ValueError):
            _hard = 0.0
        if 0.0 < _hard < 1e8:
            _nieuw = [min(_n, max(_lp, math.ceil(_hard))) for _n, _lp in zip(_nieuw, maandpieken_afname)]
        maandpieken_afname = _nieuw
        _piek_real_toegepast = True

    # v1.6: jaarpieken expliciet afname EN injectie.
    # jaarpiek_afname_kw = max(maandpieken_afname) — was in v1.5 een aparte
    # winter-piek (nov-mrt). Voor backwards-compat met de Elia-transport-
    # jaarpiek berekening bewaren we de winter-piek apart als winterpiek_afname_kw.
    jaarpiek_afname = max(maandpieken_afname) if maandpieken_afname else 0
    jaarpiek_injectie = max(maandpieken_injectie) if maandpieken_injectie else 0
    # v1.8.2: capaciteits-basis voor facturatie = GECONTRACTEERD toegangsvermogen
    # (komt uit de klantfactuur; = aansluiting.max_afname_kw). Die netkost is
    # 'sunk': ze staat vast, ongeacht hoe de sturing de reeds-betaalde kop-ruimte
    # benut. Enkel de gerealiseerde maandpiek BOVEN contract is overschrijding.
    # Zonder contract-getal (bv. echte EAN-profielen die het niet meegeven):
    # val terug op de gerealiseerde jaarpiek (= hoogste maandpiek over de periode).
    _contract_kw = 0.0
    if aansluiting:
        _contract_kw = float(aansluiting.get('toegangsvermogen_kw')
                             or aansluiting.get('max_afname_kw_hard') or 0.0)
    if _contract_kw and _contract_kw > 0:
        toegangsvermogen = math.ceil(_contract_kw)   # gecontracteerd (sunk basis)
    else:
        toegangsvermogen = jaarpiek_afname           # fallback: gerealiseerd

    # Winter-piek (nov-mrt) voor Elia transport-jaarpiek-component (v1.5-semantiek).
    winter_kw = []
    for i, ts in enumerate(timestamps):
        if ts.month in [1, 2, 3, 11, 12]:
            winter_kw.append(grid_in_kw[i])
    winterpiek_afname = math.ceil(max(winter_kw)) if winter_kw else 0

    # ---- GROEP A: ENERGIEKOST (commodity) ----
    # v1.4 refactor: DAM-tak rekent op nominatie, IMB-tak op deviation, belastingen op fysiek volume.
    # In passive-modus (geen BSP) zijn nominatie = werkelijk → identiek aan oude logica.
    # v1.5 sessie 4: tier-keuze gebruikt effectief jaarverbruik bij type="specifiek",
    # zodat klant niet in te lage schijf valt als periode-volume <<< jaarvolume.
    # Bij None (default): zelfde gedrag als v1.4 (tier op periode/totaal volume).
    _vol_voor_pricing = (
        effectief_jaarverbruik_voor_pricing
        if effectief_jaarverbruik_voor_pricing is not None and effectief_jaarverbruik_voor_pricing > 0
        else totaal_afname_mwh
    )
    pricing = resolve_contract_pricing(contract, _vol_voor_pricing)
    A = {}
    # A1. Afname energie spot — op NOMINATIE (in passive: = grid_in)
    A['afname_energie_spot'] = sum(
        nom_afn_kwh_per_kwartier[i] * spot_eur_mwh[i] / 1000.0 for i in range(N)
    )
    # A2. Markup afname (DAM-tarief uit schijf) — op NOMINATIE-volume
    A['markup_afname'] = totaal_nom_afn_mwh * pricing['markup_dam']
    # A3-5. Belastingen op FYSIEK volume (vergroening, gsc, wkk)
    # Deze zijn netvergoedingen voor wat fysiek door de meter ging.
    A['vergroening'] = totaal_afname_mwh * pricing['vergroening']
    A['gsc'] = totaal_afname_mwh * pricing['gsc']
    A['wkk'] = totaal_afname_mwh * pricing['wkk']
    # A6. Imbalance afname
    # In passive: dev = 0 → imbalance = 0 (consistent met v1.4-fix)
    # In BSP: dev × IMB per kwartier
    # In forfaitair: vast forfait per MWh op fysiek volume
    if pricing['modus'] == 'forfaitair':
        A['imbalance_afname'] = totaal_afname_mwh * pricing['markup_imb']
    else:
        # Passthrough (passief of BSP): IMB op deviation × IMB-prijs
        # In passive is dev=0 dus = 0 (correct).
        # In BSP rekent dit (grid_in - nom_afn) × IMB per kwartier.
        A['imbalance_afname'] = sum(
            afname_dev_kw[i] * dt_h * imb_eur_mwh[i] / 1000.0 for i in range(N)
        )
    # A7. Vaste kost leverancier (€/maand × aantal maanden)
    # v1.5: was × 12 hardcoded. Nu × n_maanden (default 12 → identiek aan v1.4).
    A['vaste_kost_leverancier'] = pricing['vaste_kost_maand'] * n_maanden
    # A8. Injectie energie spot (negatief = inkomst) — op NOMINATIE
    A['injectie_energie_spot'] = -sum(
        nom_inj_kwh_per_kwartier[i] * spot_eur_mwh[i] / 1000.0 for i in range(N)
    )
    # A9. Markdown injectie (positief, want minder inkomst) — op NOMINATIE-volume
    # v1.22.1 (Johan 28-10): zonder nominatie (forfaitair) geldt ENKEL de onbalans-afslag (A10) — de DAM-afslag kwam er
    #   dubbel bovenop (S1: 15 + 11 = 26 €/MWh i.p.v. 11). Contract: «imbalance is fallback wanneer geen nominatie gebeurt».
    A['markdown_injectie'] = 0.0 if pricing['modus'] == 'forfaitair' else totaal_nom_inj_mwh * pricing['markdown_dam']
    # A10. Imbalance injectie — zelfde logica als A6
    if pricing['modus'] == 'forfaitair':
        A['imbalance_injectie'] = totaal_injectie_mwh * pricing['markdown_imb']
    else:
        # IMB op deviation × IMB-prijs (negatief = inkomst, want injectie-deviation = extra verkoop)
        A['imbalance_injectie'] = -sum(
            injectie_dev_kw[i] * dt_h * imb_eur_mwh[i] / 1000.0 for i in range(N)
        )
    A['_subtotaal'] = sum(v for k, v in A.items() if not k.startswith('_'))
    A['_meta'] = {
        'leverancier': contract.get('leverancier', 'onbekend'),
        'schijf_code': pricing.get('schijf_code', ''),
        'schijf_label': pricing.get('schijf_label', ''),
        'markup_eur_mwh': pricing['markup_dam'],
        'markdown_eur_mwh': pricing['markdown_dam'],
        'modus': pricing['modus'],
    }

    # ---- GROEP B: NETGEBRUIK AFNAME ----
    B = {}
    tar_maandpiek = tarieven.get('maandpiek_eur_kw_jaar', 0.0)
    tar_jaarpiek = tarieven.get('toegangsvermogen_eur_kw_jaar', 0.0)
    tar_overschr = tarieven.get('overschrijding_toegangsvermogen_eur_kw_jaar', 0.0)
    tar_prop = tarieven.get('proportioneel_eur_mwh', 0.0)
    tar_databeheer = tarieven.get('databeheer_eur_jaar', 0.0)
    tar_reactief = tarieven.get('reactief_eur_mvarh', 0.0)

    # v1.8.6 — capaciteitskost bij overschrijding (RCA Johan):
    #   Een overschrijding van het toegangsvermogen draagt TWEE kosten, niet één:
    #    (1) MAANDPIEK (capaciteitstarief) op de VOLLEDIGE gerealiseerde maandpiek
    #        (ondergrens 2,5 kW) — NIET gecapt op contract. Piek boven contract
    #        tilt de maandpiek dus mee omhoog.
    #    (2) TOEGANGSVERMOGEN op max(contract, gerealiseerde jaarpiek): ≤ contract
    #        blijft sunk (kop-ruimte gratis); erboven stijgt het naar het
    #        gerealiseerde niveau (de facto: je zou moeten verhogen).
    #    (3) OVERSCHRIJDING = extra penalty op het deel boven contract (Fluvius LS
    #        heeft toegangsvermogen=0 maar overschrijding>0; MS omgekeerd).
    #   Zo kost een overschrijding van X kW ≈ X × (maandpiek + toegangsvermogen)
    #   + X × overschrijding — precies de kost die je met verhogen/batterij vermijdt.
    cap_contract = toegangsvermogen  # = gecontracteerd (of realized-fallback)
    _mp = lambda p: max(p, 2.5) if p > 0 else 0.0
    gem_maandpiek = sum(_mp(p) for p in maandpieken_afname) / 12.0     # VOLLE realized
    maandpieken_over = [max(0, p - cap_contract) for p in maandpieken_afname]
    gem_over = sum(maandpieken_over) / 12.0
    B['maandpiek'] = gem_maandpiek * tar_maandpiek                     # volledige gerealiseerde piek
    B['overschrijding_toegangsvermogen'] = gem_over * tar_overschr     # penalty boven contract
    # Toegangsvermogen op het GECONTRACTEERDE niveau (sunk). Bij overschrijding
    # blijft dit op contract — de klant verhoogt niet, maar betaalt de
    # overschrijdingspenalty (hierboven). Verhoogt de klant wél (verhogen-
    # opstelling), dan is cap_contract al het verhoogde niveau → dan draagt deze
    # term correct de verhogingskost (jouw formule: verhoging × toegangsvermogen).
    B['toegangsvermogen'] = cap_contract * tar_jaarpiek * prorata_factor
    # Proportioneel kWh
    _tou_b = _tou_lijst(tarieven)   # v1.32.0: tijdsafhankelijk (per uur van de dag) i.p.v. één kWh-tarief
    if _tou_b:
        B['proportioneel'] = sum(afname_kwh_per_kwartier[i] / 1000.0 * _tou_b[timestamps[i].hour] for i in range(N))
    else:
        B['proportioneel'] = totaal_afname_mwh * tar_prop
    # Reactief: cosφ=1 in v1 → 0
    B['reactief'] = 0.0
    # Databeheer (€/jaar) — v1.5: × prorata_factor (default 1.0 = identiek aan v1.4)
    B['databeheer'] = tar_databeheer * prorata_factor
    # v1.20.0 — MAXIMUMTARIEF (VREG-tarieflijst 2026, opmerkingen): de netkost per afgenomen
    #   kWh is begrensd. Onder de grens vallen: toegangsvermogen + maandpiek + kWh-tarief
    #   (netgebruik) + ODV + toeslagen. NIET: overschrijding toegangsvermogen, reactief,
    #   databeheer. Fluvius factureert MS/LS-piekmeting maandelijks → toets per maand.
    #   Bindend bij lage benuttingsgraad (bv. zomermaanden met PV: weinig kWh, piek/toegang
    #   blijven) — dan levert piekverlaging die maand niets op, minder afname wel.
    #   Waarde ontbreekt (Wallonië/Brussel, oude kaart) → geen begrenzing.
    tar_max = float(tarieven.get('maximumtarief_eur_mwh', 0.0) or 0.0)
    _mt_korting = 0.0
    _mt_maanden = []
    if tar_max > 0:
        _vol_mt = tar_prop + float(tarieven.get('odv_eur_mwh', 0.0) or 0.0) \
                  + float(tarieven.get('surcharges_eur_mwh', 0.0) or 0.0)
        _n_mnd = sum(1 for m in maand_kw_afname if m) or 1
        _tv_mnd = B['toegangsvermogen'] / _n_mnd
        for _m in range(12):
            if not maand_kw_afname[_m]:
                continue
            _mwh = maand_mwh_afname[_m]
            _kost = _tv_mnd + _mp(maandpieken_afname[_m]) * tar_maandpiek / 12.0 + _vol_mt * _mwh
            _grens = tar_max * _mwh
            if _kost > _grens:
                _mt_korting += _kost - _grens
                _mt_maanden.append(_m + 1)
    B['maximumtarief'] = -_mt_korting if _mt_korting > 0 else 0.0
    B['_subtotaal'] = sum(v for k, v in B.items() if not k.startswith('_'))
    B['_maximumtarief'] = {'eur_mwh': tar_max, 'korting_eur': round(_mt_korting, 2),
                           'bindend_maanden': _mt_maanden}

    # ---- GROEP C: NETGEBRUIK INJECTIE ----
    C = {}
    tar_inj_prop = tarieven.get('injectie_proportioneel_eur_mwh', 0.0)
    tar_inj_cap = tarieven.get('injectie_capaciteit_eur_kva_maand', 0.0)
    tar_inj_databeheer = tarieven.get('injectie_databeheer_eur_jaar', 0.0)
    tar_inj_vaste = tarieven.get('injectie_vaste_vergoeding_eur_jaar', 0.0)
    C['proportioneel'] = totaal_injectie_mwh * tar_inj_prop
    # Capaciteit injectie: gemiddelde maandpiek injectie × tarief × 12
    if maandpieken_injectie:
        gem_maandpiek_inj = sum(maandpieken_injectie) / len(maandpieken_injectie)
    else:
        gem_maandpiek_inj = 0
    C['capaciteit_injectie'] = gem_maandpiek_inj * tar_inj_cap * 12
    # Databeheer_injectie en vaste_vergoeding zijn €/jaar — v1.5: × prorata_factor.
    # (Bij default n_maanden=12: factor=1.0, identiek aan v1.4.)
    C['databeheer_injectie'] = tar_inj_databeheer * prorata_factor
    C['vaste_vergoeding'] = tar_inj_vaste * prorata_factor
    C['_subtotaal'] = sum(v for k, v in C.items() if not k.startswith('_'))

    # ---- GROEP D: TRANSPORT (Elia, indien apart) ----
    D = {}
    tar_tr_maandpiek = tarieven.get('transport_maandpiek_eur_kw_mnd', 0.0)
    tar_tr_jaarpiek = tarieven.get('transport_jaarpiek_eur_kw_jaar', 0.0)
    tar_tr_systeem = tarieven.get('transport_systeembeheer_eur_mwh', 0.0)
    tar_tr_reserves = tarieven.get('transport_reserves_eur_mwh', 0.0)
    tar_tr_markt = tarieven.get('transport_marktintegratie_eur_mwh', 0.0)
    tar_tr_beschikb = tarieven.get('transport_beschikbaar_eur_kva_jaar', 0.0)
    tar_tr_reactief = tarieven.get('transport_reactief_eur_mvarh', 0.0)

    # v1.8.6: transport-MAANDPIEK op de VOLLEDIGE gerealiseerde maandpiek (stijgt
    # mee bij overschrijding, net als de distributie-maandpiek).
    D['maandpiek_transport'] = sum(max(p, 0) for p in maandpieken_afname) * tar_tr_maandpiek
    # Elia transport-jaarpiek: gerealiseerde WINTER-piek (nov-mrt), vol.
    D['jaarpiek_transport'] = winterpiek_afname * tar_tr_jaarpiek
    D['systeembeheer'] = totaal_afname_mwh * tar_tr_systeem
    D['reserves'] = totaal_afname_mwh * tar_tr_reserves
    D['marktintegratie'] = totaal_afname_mwh * tar_tr_markt
    D['beschikbaar_vermogen'] = cap_contract * tar_tr_beschikb * prorata_factor
    D['reactief_transport'] = 0.0  # cosφ=1
    D['_subtotaal'] = sum(v for k, v in D.items() if not k.startswith('_'))

    # ---- GROEP E: HEFFINGEN ----
    E = {}
    E['odv_osp'] = totaal_afname_mwh * tarieven.get('odv_eur_mwh', 0.0)
    E['surcharges'] = totaal_afname_mwh * tarieven.get('surcharges_eur_mwh', 0.0)
    E['soldes_regulatoires'] = totaal_afname_mwh * tarieven.get('soldes_eur_mwh', 0.0)

    # Accijnzen-staffel (cumulatief per schijf) - ZAKELIJKE TARIEVEN 2026
    # Bron: Programmawet art. 419 k) 2) zakelijke sub-categorie
    # Geverifieerd via Ecopower tariefkaart januari 2026 + 10 echte facturen
    accijnzen_staffel = tarieven.get('accijnzen_staffel', [])
    # Format: [(grens_mwh, tarief_eur_mwh), ...]
    if not accijnzen_staffel:
        # Default ZAKELIJKE tarieven 2026 (NIET residentieel!)
        # Schijven cumulatief in MWh op kalenderjaarbasis
        accijnzen_staffel = [
            (3, 14.21),       # Schijf 1: 0-3 MWh/jaar
            (20, 14.21),      # Schijf 2: 3-20 MWh/jaar
            (50, 12.09),      # Schijf 3: 20-50 MWh/jaar
            (1000, 11.39),    # Schijf 4: 50-1000 MWh/jaar
            (9999999, 10.00),  # Schijf 5: >1000 MWh/jaar (te verifiëren)
        ]
    accijns_basis = tarieven.get('accijns_basis_eur_mwh', 0.0)  # voor LS: 1.9261

    if effectief_jaarverbruik_voor_pricing is not None and effectief_jaarverbruik_voor_pricing > 0:
        # v1.5 sessie 4: bij type="specifiek" wordt de schijf bepaald op het
        # GEPROJECTEERDE jaarverbruik (zodat klant niet in te lage schijf valt),
        # daarna geprorateerd naar werkelijke periode-volume via volume-fractie.
        # Berekening:
        #   1. Volledig jaarbedrag bij effectief_jaarverbruik (cumulatief over schijven)
        #   2. accijns_periode = jaarbedrag × (totaal_afname_mwh / effectief_jaarverbruik)
        # Dit komt mathematisch overeen met "gemiddeld tarief over schijven" × periode-volume.
        jaarbedrag_acc = effectief_jaarverbruik_voor_pricing * accijns_basis
        rest_mwh = effectief_jaarverbruik_voor_pricing
        vorig_grens = 0
        for grens, tarief in accijnzen_staffel:
            schijf_mwh = max(0, min(rest_mwh, grens - vorig_grens))
            if schijf_mwh <= 0:
                break
            jaarbedrag_acc += schijf_mwh * tarief
            rest_mwh -= schijf_mwh
            vorig_grens = grens
            if rest_mwh <= 0:
                break
        accijns_totaal = jaarbedrag_acc * (totaal_afname_mwh / effectief_jaarverbruik_voor_pricing)
    else:
        # v1.4 gedrag: cumulatief op periode-volume direct.
        accijns_totaal = totaal_afname_mwh * accijns_basis  # gewone accijns (LS only)
        rest_mwh = totaal_afname_mwh
        vorig_grens = 0
        for grens, tarief in accijnzen_staffel:
            schijf_mwh = max(0, min(rest_mwh, grens - vorig_grens))
            if schijf_mwh <= 0:
                break
            accijns_totaal += schijf_mwh * tarief
            rest_mwh -= schijf_mwh
            vorig_grens = grens
            if rest_mwh <= 0:
                break
    E['accijnzen'] = accijns_totaal

    # Energiefonds Vlaanderen (vast €/jaar, BTW-vrij) — v1.5: × prorata_factor.
    E['energiefonds_vlaanderen'] = tarieven.get('energiefonds_eur_jaar', 0.0) * prorata_factor
    E['_subtotaal'] = sum(v for k, v in E.items() if not k.startswith('_'))

    # ---- TOTAAL ----
    subtotaal_excl_btw = A['_subtotaal'] + B['_subtotaal'] + C['_subtotaal'] + D['_subtotaal'] + E['_subtotaal']
    # BTW 21% op alles BEHALVE energiefonds
    btw_basis = subtotaal_excl_btw - E['energiefonds_vlaanderen']
    btw_bedrag = btw_basis * 0.21
    totaal_incl_btw = btw_basis * 1.21 + E['energiefonds_vlaanderen']

    # v1.10.1: heldere injectie-opbrengst (periode). Energie-inkomst = spot-opbrengst op de
    # geïnjecteerde MWh minus markdown/imbalance (groep A). Netkosten = groep C. Netto = inkomst − netkost.
    _inj_energie_opbrengst = -(A.get('injectie_energie_spot', 0.0)
                               + A.get('markdown_injectie', 0.0)
                               + A.get('imbalance_injectie', 0.0))
    _inj_netkost = C.get('_subtotaal', 0.0)
    _inj_opbrengst_netto = _inj_energie_opbrengst - _inj_netkost

    return {
        'groepen': {
            'A_energiekost': A,
            'B_netgebruik_afname': B,
            'C_netgebruik_injectie': C,
            'D_transport': D,
            'E_heffingen': E,
        },
        'subtotaal_excl_btw': subtotaal_excl_btw,
        'btw_bedrag': btw_bedrag,
        'totaal_incl_btw': totaal_incl_btw,
        'maandpieken_afname_kw': maandpieken_afname,
        'maandpieken_afname_lp_kw': maandpieken_afname_lp,          # v1.15.0: LP-pieken (perfecte voorkennis)
        'piek_realisatie': (float(piek_realisatie) if _piek_real_toegepast else None),
        'maandpieken_injectie_kw': maandpieken_injectie,
        # v1.6: expliciete splitsing afname/injectie. toegangsvermogen_kw blijft
        # als backwards-compat alias voor jaarpiek_afname_kw.
        'jaarpiek_afname_kw': jaarpiek_afname,        # = max(maandpieken_afname)
        'jaarpiek_injectie_kw': jaarpiek_injectie,    # NIEUW v1.6
        'toegangsvermogen_kw': toegangsvermogen,      # alias = jaarpiek_afname_kw
        # v1.6: winter-piek (nov-mrt) bewaard voor traceability — was in v1.5
        # de betekenis van jaarpiek_afname_kw.
        'winterpiek_afname_kw': winterpiek_afname,
        'maand_mwh_afname': maand_mwh_afname,
        'maand_mwh_injectie': maand_mwh_injectie,
        # v1.10.1: heldere injectie-opbrengst (periode)
        'injectie_energie_opbrengst_eur': _inj_energie_opbrengst,
        'injectie_netkost_eur': _inj_netkost,
        'injectie_opbrengst_eur': _inj_opbrengst_netto,
    }


# v1.30.0 (Johan 26-11): BTW PARTICULIER. Een particulier betaalt btw op de stroomfactuur (6 %, residentieel) en kan die niet
#   recupereren; de injectie-opbrengst van een particulier is btw-vrij. Met inp['btw_klant_pct'] > 0 rekent de jaarfactuur
#   wat de klant ECHT betaalt: elke afnamepost (A afname, B, C, D, E behalve het energiefonds) × (1 + pct/100); de injectie-
#   energie (A injectie_energie_spot, markdown_injectie, imbalance_injectie) blijft ongemoeid. 'subtotaal_excl_btw' wordt
#   dan de klantkost INCL. btw (zodat elke afgeleide — besparing, factuur, laadkost — in dezelfde eenheid rekent); het echte
#   bedrag excl. btw staat in 'subtotaal_zonder_btw'. Zonder het veld (bedrijf): identiek aan v1.29.0.
_BTW_A_INJECTIE = ('injectie_energie_spot', 'markdown_injectie', 'imbalance_injectie')
def _pas_btw_klant_toe(factuur: dict, pct: float) -> dict:
    try:
        pct = float(pct or 0.0)
    except (TypeError, ValueError):
        pct = 0.0
    if pct <= 0 or not isinstance(factuur, dict):
        return factuur
    f = 1.0 + pct / 100.0
    g = factuur.get('groepen') or {}
    excl = float(factuur.get('subtotaal_excl_btw') or 0.0)
    for gk in ('A_energiekost', 'B_netgebruik_afname', 'C_netgebruik_injectie', 'D_transport', 'E_heffingen'):
        G = g.get(gk)
        if not isinstance(G, dict):
            continue
        for k, v in list(G.items()):
            if k.startswith('_') or not isinstance(v, (int, float)):
                continue
            if gk == 'A_energiekost' and k in _BTW_A_INJECTIE:
                continue
            if gk == 'E_heffingen' and k == 'energiefonds_vlaanderen':
                continue
            G[k] = v * f
        G['_subtotaal'] = sum(v for k, v in G.items() if not k.startswith('_') and isinstance(v, (int, float)))
    incl = sum(float((g.get(gk) or {}).get('_subtotaal') or 0.0) for gk in
               ('A_energiekost', 'B_netgebruik_afname', 'C_netgebruik_injectie', 'D_transport', 'E_heffingen'))
    factuur['subtotaal_zonder_btw'] = excl
    factuur['subtotaal_excl_btw'] = incl          # = klantkost incl. btw (zie hierboven)
    factuur['btw_bedrag'] = incl - excl
    factuur['totaal_incl_btw'] = incl
    factuur['btw_klant_pct'] = pct
    _inj_netkost = float((g.get('C_netgebruik_injectie') or {}).get('_subtotaal') or 0.0)
    factuur['injectie_netkost_eur'] = _inj_netkost
    factuur['injectie_opbrengst_eur'] = float(factuur.get('injectie_energie_opbrengst_eur') or 0.0) - _inj_netkost
    return factuur


# =============================================================================
# HOOFDSIMULATIE
# =============================================================================


def lp_dispatch_day_stacked(
    consumption_kw: list,         # 96 kwartieren — werkelijk verbruik
    pv_kw: list,                  # 96 kwartieren — PV (0 voor battery-only)
    spot_eur_mwh: list,           # 96 kwartieren — DAM prijs
    imb_eur_mwh: list,            # 96 kwartieren — IMB prijs (perfect foresight)
    soc_start_kwh: float,
    batterij: dict,
    aansluiting: dict,
    contract: dict,
    cyclus_kost_eur_per_kwh: float,
    dc_bus_kw: list = None,       # v1.34.0: DC-gekoppelde lader
) -> dict:
    """
    Stacked batterij-dispatch: twee-staps LP.

    Stap 1 (DAM-LP): optimaliseer op spot → geeft nominatie grid_in/out
    Stap 2 (IMB-LP): optimaliseer op IMB  → geeft werkelijke grid_in/out

    Factuur:
      - DAM-component: nominatie × (spot + markup)
      - IMB-component: (werkelijk - nominatie) × IMB (geen markup)
      - Cyclus-kost: op ontladen volume

    Dit modelleert de ref "Realistic/Stacked":
      de batterij nomineert op DAM, realiseert op IMB-spreads.
    """
    H = 96
    dt_h = 0.25

    kw_batt = batterij['kw']
    kwh_batt = batterij['kwh']
    dod = batterij['dod_pct'] / 100.0 if batterij['dod_pct'] > 1.5 else batterij['dod_pct']
    rte = batterij['rte_pct'] / 100.0 if batterij['rte_pct'] > 1.5 else batterij['rte_pct']
    eta = math.sqrt(rte)

    soc_min = 0.0
    soc_max = kwh_batt * dod

    max_afname_hard = aansluiting.get('max_afname_kw_hard', 1e9)
    max_injectie_hard = aansluiting.get('max_injectie_kw_hard', 1e9)
    tar_afname = aansluiting.get('tarief_overschrijding_afname_eur_per_kw_jaar', 62.47)
    tar_injectie = aansluiting.get('tarief_overschrijding_injectie_eur_per_kw_jaar', 1.0)
    # v1.6: alleen zachte penalties. Harde bounds zitten in LpVariable upper bound.
    pen_afname_zacht = tar_afname / 12.0
    pen_injectie_zacht = tar_injectie / 12.0
    max_afname_zacht   = aansluiting.get('max_afname_kw_zacht', 1e9)
    max_injectie_zacht = aansluiting.get('max_injectie_kw_zacht', 1e9)

    jaarverb = contract.get('jaarverbruik_mwh', 200.0)
    pricing  = resolve_contract_pricing(contract, jaarverb)
    markup   = pricing['markup_dam']
    markdown = pricing['markdown_dam']

    # v1.8.4: grid_in nooit boven de natuurlijke lastpiek (geen piek-inflatie).
    _gin_cap = _gin_cap_normaal(consumption_kw, pv_kw, max_afname_hard)

    def solve_lp(prijs: list, label: str):
        """Generieke LP: minimaliseer energiekost op gegeven prijs."""
        prob = pulp.LpProblem(f'batt_stacked_{label}', pulp.LpMinimize)
        p_ch  = [pulp.LpVariable(f'pch_{t}',  0, kw_batt)         for t in range(H)]
        p_dis = [pulp.LpVariable(f'pdis_{t}', 0, kw_batt)         for t in range(H)]
        gin   = [pulp.LpVariable(f'gin_{t}',  0, _gin_cap)        for t in range(H)]
        gout  = [pulp.LpVariable(f'gout_{t}', 0, max_injectie_hard) for t in range(H)]
        soc   = [pulp.LpVariable(f'soc_{t}',  soc_min, soc_max)   for t in range(H+1)]
        oaz   = [pulp.LpVariable(f'oaz_{t}',  0) for t in range(H)]
        oiz   = [pulp.LpVariable(f'oiz_{t}',  0) for t in range(H)]
        # v1.34.0: DC-gekoppelde lader — vaste last op de DC-bus (uit de laadtoestand), met tekort-slack (nooit infeasible)
        _dcb = [ (max(0.0, float(dc_bus_kw[t])) if (dc_bus_kw and t < len(dc_bus_kw)) else 0.0) for t in range(H) ]
        _dcm = [pulp.LpVariable(f'dcm_{t}', 0, _dcb[t]) for t in range(H)] if any(x > 0 for x in _dcb) else None

        prob += soc[0] == soc_start_kwh

        for t in range(H):
            net_kw = consumption_kw[t] - pv_kw[t]
            prob += gin[t] - gout[t] + p_dis[t] - p_ch[t] == net_kw
            prob += soc[t+1] == soc[t] + eta * p_ch[t] * dt_h - (1.0/eta) * p_dis[t] * dt_h - (((1.0 / eta) * (_dcb[t] - _dcm[t]) * dt_h) if _dcm else 0)
            prob += p_ch[t] + p_dis[t] <= kw_batt
            prob += oaz[t] >= gin[t] - max_afname_zacht
            prob += oiz[t] >= gout[t] - max_injectie_zacht

        obj = []
        # v1.6: anti-fake-volume eps op (gin + gout)
        eps_penalty = 1.0 / 1000.0
        for t in range(H):
            prijs_afn = (prijs[t] + markup + float(contract.get('_lp_vol_afn', 0.0) or 0.0) + _tou_t(contract, t)) / 1000.0   # v1.16.0; v1.32.0: + TOU
            prijs_inj = (prijs[t] - markdown - float(contract.get('_lp_vol_inj', 0.0) or 0.0)) / 1000.0
            obj.append(prijs_afn  * gin[t]  * dt_h)
            obj.append(-prijs_inj * gout[t] * dt_h)
            obj.append(cyclus_kost_eur_per_kwh * p_dis[t] * dt_h)
            obj.append(pen_afname_zacht   * oaz[t])
            obj.append(pen_injectie_zacht * oiz[t])
            obj.append(eps_penalty * (gin[t] + gout[t]) * dt_h)

        if _dcm:
            obj.append(1000.0 * pulp.lpSum(_dcm) * dt_h)   # v1.34.0
        prob += pulp.lpSum(obj)
        # v1.6: opvangen van status (was weggegooid in v1.5 — RCA defect 2).
        status = prob.solve(pulp.PULP_CBC_CMD(msg=0, timeLimit=10))
        status_str = pulp.LpStatus[status]
        if status_str != 'Optimal':
            log.warning(f"Stacked-LP ({label}) non-optimal: {status_str}")

        gin_vals = [pulp.value(v) or 0.0 for v in gin]
        gout_vals = [pulp.value(v) or 0.0 for v in gout]
        pch_vals = [max(0.0, pulp.value(v) or 0.0) for v in p_ch]
        pdis_vals = [max(0.0, pulp.value(v) or 0.0) for v in p_dis]

        # v1.6 post-solve clip
        _tol = 0.01
        if gin_vals and max(gin_vals) > max_afname_hard + _tol:
            log.warning(f"Stacked-LP ({label}) gin bound-violation: max={max(gin_vals):.2f} > cap={max_afname_hard:.2f} — clip")
            gin_vals = [min(v, max_afname_hard) for v in gin_vals]
        if gout_vals and max(gout_vals) > max_injectie_hard + _tol:
            log.warning(f"Stacked-LP ({label}) gout bound-violation: max={max(gout_vals):.2f} > cap={max_injectie_hard:.2f} — clip")
            gout_vals = [min(v, max_injectie_hard) for v in gout_vals]
        if pch_vals and max(pch_vals) > kw_batt + _tol:
            pch_vals = [min(v, kw_batt) for v in pch_vals]
        if pdis_vals and max(pdis_vals) > kw_batt + _tol:
            pdis_vals = [min(v, kw_batt) for v in pdis_vals]

        return {
            'p_charge':    pch_vals,
            'p_discharge': pdis_vals,
            'grid_in':     gin_vals,
            'grid_out':    gout_vals,
            'soc':         [pulp.value(v) or 0.0 for v in soc],
            'over_afn_zacht':  [pulp.value(v) or 0.0 for v in oaz],
            'over_inj_zacht':  [pulp.value(v) or 0.0 for v in oiz],
            # v1.6: over_*_hard zijn vervallen — leveren 0-arrays voor backwards-compat
            'over_afn_hard':   [0.0] * H,
            'over_inj_hard':   [0.0] * H,
            'lp_status':       status_str,
        }

    # Stap 1: nominatie op DAM
    dam_result = solve_lp(spot_eur_mwh, 'dam')
    nom_grid_in  = dam_result['grid_in']
    nom_grid_out = dam_result['grid_out']
    nom_soc_end  = dam_result['soc'][-1]

    # Stap 2: werkelijke dispatch op IMB
    imb_result = solve_lp(imb_eur_mwh, 'imb')

    # Combineer: werkelijke fysieke dispatch + nominatie voor factuurdecompositie
    result = dict(imb_result)
    result['nom_grid_in']  = nom_grid_in
    result['nom_grid_out'] = nom_grid_out
    return result


def _run_simulation_kern(inp: dict) -> dict:
    log.info("=== Fluctus Simulator v1.7 — start ===")

    rng = random.Random(inp.get('random_seed', 42))

    # ---- Sim-periode opbouwen ----
    van = parse_iso_date(inp['simulatieperiode']['van'])
    tot = parse_iso_date(inp['simulatieperiode']['tot'])
    sim_timestamps = []
    cur = van
    while cur < tot:
        sim_timestamps.append(cur)
        cur = cur + timedelta(minutes=15)
    N = len(sim_timestamps)
    log.info(f"Sim-periode: {van.date()} → {tot.date()} = {N} kwartieren ({N/96:.0f} dagen)")

    # ---- v1.5 sessie 4: detecteer simulatieperiode-type ----
    # type="specifiek": jaarverbruik_mwh wordt geinterpreteerd als periode-volume.
    #                   Bereken effectief jaarverbruik en n_kalendermaanden voor
    #                   doorgave aan build_consumption_profile en bereken_jaarfactuur.
    # type ontbreekt of != "specifiek": v1.4 gedrag (jaarverbruik_mwh = jaarvolume,
    #                                    n_maanden hardcoded 12, geen tier-override).
    periode_type = (inp['simulatieperiode'].get('type') or 'kalenderjaar').lower()
    is_specifiek = (periode_type == 'specifiek')

    # Default: identiek aan v1.4
    effectief_jaarverbruik_mwh = None
    n_maanden_voor_factuur = 12
    jaarverbruik_mwh_voor_profiel = inp['jaarverbruik_mwh']

    if is_specifiek:
        # Periode-volume in MWh (= factuur-afname)
        periode_volume_mwh = inp['jaarverbruik_mwh']
        # Profielfractie in periode via weekdag-bewuste 2025-mapping
        profielfractie = _profielfractie_in_periode(inp['profiel_kwartier'], sim_timestamps)
        if profielfractie <= 0:
            log.error(
                f"type=specifiek maar profielfractie_in_periode={profielfractie:.6f} ≤ 0. "
                f"Kan effectief jaarverbruik niet berekenen — val terug op v1.4 gedrag."
            )
            is_specifiek = False
        else:
            effectief_jaarverbruik_mwh = periode_volume_mwh / profielfractie
            n_maanden_voor_factuur = _n_kalendermaanden_in_periode(sim_timestamps)
            # Geef effectief jaarverbruik door aan build_consumption_profile zodat
            # de SOM van consumption_kw over de periode = periode_volume_mwh.
            # Wiskundig: effectief × profielfractie = periode_volume → klopt.
            jaarverbruik_mwh_voor_profiel = effectief_jaarverbruik_mwh
            log.info(
                f"type=specifiek: periode_volume={periode_volume_mwh:.2f} MWh, "
                f"profielfractie={profielfractie:.4f}, "
                f"effectief_jaarverbruik={effectief_jaarverbruik_mwh:.2f} MWh, "
                f"n_kalendermaanden={n_maanden_voor_factuur}"
            )

    # ---- Profielen opbouwen ----
    log.info("Profielen opbouwen…")
    consumption_kw = build_consumption_profile(
        inp['profiel_kwartier'],
        jaarverbruik_mwh_voor_profiel,
        inp.get('aanvullingen', {}),
        sim_timestamps,
    )
    log.info(f"Consumptie: max={max(consumption_kw):.1f} kW, gem={sum(consumption_kw)/N:.1f} kW, totaal={sum(consumption_kw)*0.25/1000:.1f} MWh")

    # ── LAADPLEINEN (v1.8): bestaand EV-verbruik uit het basisprofiel schalen ──
    # De energie van BESTAANDE laadpleinen zit al in het factuur-jaarverbruik.
    # We schalen die proportioneel weg zodat de periode-som klopt; alle laadpleinen
    # (bestaand + nieuw) worden daarna als flexibele EV-last toegevoegd (na marktdata).
    _lp_prep = _laadplein_prep(inp, sim_timestamps)
    if _lp_prep['bestaand_periode_mwh'] > 0:
        _base_mwh = sum(consumption_kw) * 0.25 / 1000.0
        if _base_mwh > _lp_prep['bestaand_periode_mwh']:
            _factor = 1.0 - _lp_prep['bestaand_periode_mwh'] / _base_mwh
            consumption_kw = [c * _factor for c in consumption_kw]
            log.info(f"Laadpleinen: {_lp_prep['bestaand_periode_mwh']:.2f} MWh bestaand EV-verbruik uit basisprofiel geschaald (factor {_factor:.3f})")
        else:
            log.warning(f"Bestaand EV-verbruik ({_lp_prep['bestaand_periode_mwh']:.2f} MWh) >= basisverbruik ({_base_mwh:.2f} MWh) — niet afgetrokken.")

    # ── PV PROFIEL + CLIPPING (v1.5) ──────────────────────────────────────────
    # Volgorde:
    #   1. Vormfactor België × kWp  →  bruto potentieel per kwartier (kW)
    #   2. Cap op omvormer (inverter_kw)  →  AC-clipping
    #   3. Cap op max injectie (aansluiting + lokaal verbruik)  →  grid-clipping
    #      (stap 3 zit impliciet in de LP/passieve dispatch via max_injectie_kw_hard,
    #       maar we passen pv_kw ook expliciet aan zodat KPI's correct zijn)

    _pv_kwp       = inp['pv'].get('kwp', 0)
    _inv_tabel    = {125: 96, 150: 115, 200: 153}
    _pv_inv_kw    = inp['pv'].get('inverter_kw',
                    _inv_tabel.get(_pv_kwp, round(_pv_kwp * 0.77)) if _pv_kwp > 0 else 0)
    _max_inj_kw   = inp['aansluiting'].get('max_injectie_kw_hard',
                    inp['aansluiting'].get('max_injectie_kw_zacht', 1e9))
    _max_afn_kw   = inp['aansluiting'].get('max_afname_kw_hard', 80)
    _edge_case_waarschuwing = None

    # Stap 1: bouw bruto PV-profiel op basis van vormfactor
    pv_kw = build_pv_profile(
        inp['pv'].get('vorm_kwartier', []),
        _pv_kwp,
        inp['pv'].get('specifiek_rendement_kwh_per_kwp', 900),
        sim_timestamps,
    )

    if _pv_kwp > 0 and max(pv_kw) > 0:
        _mwh_bruto = sum(pv_kw) * 0.25 / 1000

        # Stap 2: omvormer-clipping (AC-vermogen limiet)
        if _pv_inv_kw and max(pv_kw) > _pv_inv_kw:
            pv_kw = [min(p, _pv_inv_kw) for p in pv_kw]
            _clip_inv = _mwh_bruto - sum(pv_kw) * 0.25 / 1000
            log.info(f"PV: omvormer-clipping {_clip_inv:.2f} MWh (cap {_pv_inv_kw:.0f} kW)")

        # Stap 3: grid-clipping op max injectie + lokaal verbruik
        # Alleen toepassen zonder batterij — met batterij handelt de LP dit intern af
        _mwh_na_inv = sum(pv_kw) * 0.25 / 1000
        _heeft_batterij = inp['batterij'].get('kwh', 0) > 0
        if not _heeft_batterij:
            pv_kw = [min(pv_kw[i], _max_inj_kw + consumption_kw[i]) for i in range(N)]
        _clip_grid = _mwh_na_inv - sum(pv_kw) * 0.25 / 1000
        if _clip_grid > 0.01:
            log.info(f"PV: grid-clipping {_clip_grid:.2f} MWh "
                     f"(injectie-cap {_max_inj_kw:.0f} kW + lokaal verbruik)")

        _mwh_netto = sum(pv_kw) * 0.25 / 1000
        log.info(f"PV: max={max(pv_kw):.1f} kW, netto={_mwh_netto:.1f} MWh "
                 f"(bruto={_mwh_bruto:.1f}, inv-clip={_mwh_bruto-_mwh_na_inv:.1f}, "
                 f"grid-clip={_clip_grid:.1f})")

        # Waarschuwing: als omvormer groter is dan aansluiting zonder voldoende BESS-buffer
        _batt_kw   = inp['batterij'].get('kw', 0)
        _pv_ratio  = _pv_inv_kw / _max_afn_kw if _max_afn_kw > 0 else 0
        _bess_ratio= _batt_kw   / _max_afn_kw if _max_afn_kw > 0 else 0
        if _pv_ratio > 1.5 and _bess_ratio < 0.3:
            _edge_case_waarschuwing = (
                f"Let op: PV-omvormer ({_pv_inv_kw:.0f} kW) is {_pv_ratio:.1f}\u00d7 groter "
                f"dan het toegangsvermogen ({_max_afn_kw:.0f} kW) "
                f"zonder voldoende batterijbuffer ({_batt_kw:.0f} kW). "
                f"Simulator kan tot ~6% afwijken — gebruik met voorzichtigheid."
            )
            log.warning(f"WAARSCHUWING: {_edge_case_waarschuwing}")
    else:
        log.info("PV: geen productie")

    # ---- Markt-data ----
    spot_actual = inp['markt']['spot_kwartier']
    imb_actual = inp['markt'].get('imb_kwartier', spot_actual)
    if len(spot_actual) != N:
        log.warning(f"Spot heeft {len(spot_actual)} waarden, sim heeft {N} kwartieren. Truncate/pad.")
        if len(spot_actual) < N:
            spot_actual = spot_actual + [spot_actual[-1]] * (N - len(spot_actual))
            imb_actual = imb_actual + [imb_actual[-1]] * (N - len(imb_actual))
        else:
            spot_actual = spot_actual[:N]
            imb_actual = imb_actual[:N]

    # ── LAADPLEINEN (v1.8): flexibele EV-laadlast toevoegen ──────────────────
    # Modus volgt de 3-sturingen-variant: geen_arbitrage → onmiddellijk (dom laden);
    # bsp actief → shift op onbalans; anders → shift op spot + PV-zelfconsumptie.
    _ev_load = [0.0] * N
    _dc_bus_kw = None   # v1.34.0
    _ev_mwh = 0.0
    _ev_per_plein = []   # v1.9: per-laadplein kwartier-arrays (financieel rapport)
    _load_gebouw_kw = None   # v1.10.2: gebouwlast (vóór EV-merge) voor de PV gebouw/laadplein-split
    _lp_cap = None
    _conn_verhoogd_kw = 0.0   # v1.8.10: auto-verhoging aansluiting bij te kleine batterij
    _nk_extra = 0.0   # v1.35.0: manuele top van een plein (net_kva) boven het toegangsvermogen
    _conn_hard = inp['aansluiting'].get('max_afname_kw_hard', 1e12)
    if _lp_prep['pleinen']:
        # Capaciteits-check + dimensionering (t.o.v. het HUIDIGE toegangsvermogen, zonder batterij):
        # past de laadvraag binnen het venster onder de aansluiting? Zo niet → verhoging/batterij-advies.
        _lp_cap = _laadplein_capaciteit(_lp_prep, sim_timestamps, spot_actual, imb_actual,
                                        pv_kw, consumption_kw, _conn_hard)
        if inp.get('geen_arbitrage', False):
            # v1.8.5: variant 1 = GEEN sturing. EV laadt onmiddellijk en wordt
            # NIET getemperd door het toegangsvermogen (batterij idle) → de totale
            # afname mag boven het toegangsvermogen uitkomen. Dit toont de
            # overschrijding die je zonder sturing zou dragen (referentie).
            _ev_modus = 'onmiddellijk'
            _ev_conn = 1e12
            _batt_kw = 0.0
            _batt_usable_kwh = 0.0
        else:
            # Variant 2 & 3: connection-aware laden — de totale afname (verbruik +
            # EV + batterij) blijft ONDER het toegangsvermogen (batterij buffert).
            _ev_modus = 'shift_onbalans' if inp.get('bsp', {}).get('actief', False) else 'shift_spot'
            _ev_conn = _conn_hard
            try:
                _nk = max([float(r.get('net_kva') or 0) for r in _lp_prep['pleinen'] if r.get('net_begrensd')] or [0.0])
            except Exception:
                _nk = 0.0
            if _nk > _ev_conn + 1e-6 and _ev_conn < 1e11:   # v1.35.0: manuele top → vaste verzwaring tot die waarde
                _nk_extra = round(_nk - _ev_conn, 1)
                _ev_conn = _nk
                _conn_hard = _nk
                inp['aansluiting']['max_afname_kw_hard'] = _nk
                if inp['aansluiting'].get('max_afname_kw_zacht', 0) < _nk:
                    inp['aansluiting']['max_afname_kw_zacht'] = _nk
                log.info(f"Laadplein: manuele top {_nk:.0f} kVA → toegangsvermogen +{_nk_extra:.0f} kW")
            _batt_kw = inp['batterij'].get('kw', 0) or 0
            # v1.9.1: bruikbare batterij-energie per laadsessie = kWh × DoD (begrenst de EV-headroom).
            _batt_dod = (inp['batterij'].get('dod_pct', 90) or 90) / 100.0
            _batt_usable_kwh = (inp['batterij'].get('kwh', 0) or 0) * _batt_dod
        _ev_per_plein = []
        # grid_first (Johan 16-08): bij een VASTE aansluiting (Simuleer) laden we grid-first onder de transfo,
        # batterij enkel als bijvulling, rest = echt tekort. Bij Ontwerp (auto-verhoging) blijft het oude gedrag.
        _grid_first = bool(inp.get('geen_aansluiting_verhoging', False))
        _ev_load, _ev_tekort = _bouw_ev_load(_lp_prep, sim_timestamps, spot_actual, imb_actual,
                                             pv_kw, consumption_kw, _ev_modus,
                                             connection_kw=_ev_conn, battery_kw=_batt_kw,
                                             per_plein_out=_ev_per_plein, battery_kwh=_batt_usable_kwh,
                                             grid_first=_grid_first)
        # v1.8.10: MANUELE BATTERIJ ONTOEREIKEND (variant 2/3) → verhoog het
        # toegangsvermogen tot de laadvraag haalbaar wordt, i.p.v. dagen te
        # verliezen. (Variant 1 laadt ongetemperd op 1e12 → geen tekort, geen raise.)
        # v1.8.11: vlag 'geen_aansluiting_verhoging' (groeipad) → NIET verhogen, wél clippen;
        # zo blijft de aansluiting vast en toont geladen_mwh wat er écht onder past.
        _conn_verhoogd_kw = _nk_extra   # v1.35.0 (was 0.0)
        # v1.14: bij een BEZOEKERS-plein is tekort = gemiste sessies BY DESIGN (throttling) —
        # de aansluiting wordt bewust NIET verhoogd; de batterij + vrije ruimte bepalen de service.
        _has_bezoekers = any(r.get('modus') == 'bezoekers' for r in _lp_prep['pleinen'])
        # v1.17.0: inp['bezoekers_leveren'] (EK) → ook een betalend plein moet volledig geleverd worden: de aansluiting
        #   stijgt dan net als bij een wagenpark (gebouw + plein op dezelfde aansluiting). Generator-pleinen niet.
        if _has_bezoekers and bool(inp.get('bezoekers_leveren')) and \
                any(r.get('modus') == 'bezoekers' and not r.get('generator') for r in _lp_prep['pleinen']):
            _has_bezoekers = False
        if (not inp.get('geen_arbitrage', False)) and (not inp.get('geen_aansluiting_verhoging', False)) \
                and (not _has_bezoekers) and (_ev_tekort - float((_lp_prep.get('_dc_tekort') or [0.0])[0]) - float((_lp_prep.get('_nb_tekort') or [0.0])[0])) > 1e-6 and _ev_conn < 1e11:   # v1.34.0: tekort op de DC-bus verhoogt de aansluiting niet · v1.35.0: ook niet op een plein binnen het toegangsvermogen
            _lo = _ev_conn
            _hi = _ev_conn + _lp_prep['tot_cap_kw'] + (max(consumption_kw) if consumption_kw else 0.0) + 1.0
            for _ in range(28):
                _mid = (_lo + _hi) / 2.0
                _, _tk = _bouw_ev_load(_lp_prep, sim_timestamps, spot_actual, imb_actual,
                                       pv_kw, consumption_kw, _ev_modus,
                                       connection_kw=_mid, battery_kw=_batt_kw, battery_kwh=_batt_usable_kwh)
                _tk = _tk - float((_lp_prep.get('_dc_tekort') or [0.0])[0]) - float((_lp_prep.get('_nb_tekort') or [0.0])[0])   # v1.35.0: enkel de pleinen die volledig geleverd moeten worden
                if _tk <= 1e-6:
                    _hi = _mid
                else:
                    _lo = _mid
            _conn_verhoogd_kw = round(_hi - _ev_conn + _nk_extra, 1)
            _ev_conn = _hi
            _conn_hard = _hi
            # Downstream (dispatch + factuur) gebruikt de verhoogde aansluiting.
            inp['aansluiting']['max_afname_kw_hard'] = _hi
            if inp['aansluiting'].get('max_afname_kw_zacht', 0) < _hi:
                inp['aansluiting']['max_afname_kw_zacht'] = _hi
            _ev_per_plein = []
            _ev_load, _ev_tekort = _bouw_ev_load(_lp_prep, sim_timestamps, spot_actual, imb_actual,
                                                 pv_kw, consumption_kw, _ev_modus,
                                                 connection_kw=_ev_conn, battery_kw=_batt_kw,
                                                 per_plein_out=_ev_per_plein, battery_kwh=_batt_usable_kwh)
            _w = (f"Manuele batterij ontoereikend voor de laadvraag → toegangsvermogen "
                  f"verhoogd met ~{_conn_verhoogd_kw:.0f} kW (naar {_hi:.0f} kW) zodat alles "
                  f"laadt. Overweeg een grotere batterij om die verhoging te vermijden.")
            _edge_case_waarschuwing = (_edge_case_waarschuwing + ' ' + _w) if _edge_case_waarschuwing else _w
            log.warning(_w)
        _ev_mwh = sum(_ev_load) * 0.25 / 1000.0
        _dc_bus_kw = _lp_prep.get('_dc_bus_kw') if (_batt_kw > 0) else None   # v1.34.0: DC-gekoppelde lader (vaste last op de batterij in de LP)
        if _dc_bus_kw is not None and len(_dc_bus_kw) == N and sum(_dc_bus_kw) > 0:
            _dc_bus_mwh = sum(_dc_bus_kw) * 0.25 / 1000.0
            log.info(f"DC-lader op de batterij: {_dc_bus_mwh:.2f} MWh van de DC-bus (piek {max(_dc_bus_kw):.0f} kW), niet over de aansluiting")
        else:
            _dc_bus_kw = None
        _load_gebouw_kw = list(consumption_kw)   # v1.10.2: gebouwlast vastleggen vóór de EV-merge
        consumption_kw = [consumption_kw[i] + _ev_load[i] for i in range(N)]
        log.info(
            f"Laadpleinen: EV-last +{_ev_mwh:.2f} MWh (modus={_ev_modus}, piek {max(_ev_load):.0f} kW, "
            f"cap {_lp_prep['tot_cap_kw']:.0f} kW). Capaciteit: "
            + ('OK' if _lp_cap['voldoende'] else
               f"TEKORT — verhoging {_lp_cap['verhoging_kw']:.0f} kW OF batterij "
               f"{_lp_cap['advies_batterij_kw']:.0f} kW / {_lp_cap['advies_batterij_kwh']:.0f} kWh")
        )
        if not _lp_cap['voldoende']:
            _w = (f"Toegangsvermogen ontoereikend voor de laadvraag: {_lp_cap['tekort_mwh']:.2f} MWh "
                  f"raakt niet geladen in het venster. Verhoog het toegangsvermogen met "
                  f"~{_lp_cap['verhoging_kw']:.0f} kW, OF voorzie een batterij van "
                  f"~{_lp_cap['advies_batterij_kw']:.0f} kW / {_lp_cap['advies_batterij_kwh']:.0f} kWh.")
            _edge_case_waarschuwing = (_edge_case_waarschuwing + ' ' + _w) if _edge_case_waarschuwing else _w
            log.warning(_w)

    # ---- PV-curtailment (v1.3) ----
    # Strategie: cap PV op eigen verbruik wanneer DAM (spot) onder een ingestelde drempel zakt.
    # Trigger: spot_actual[i] < trigger_eur_mwh
    # Effect:  pv_kw[i] = min(pv_kw[i], consumption_kw[i])  → injectie wordt 0, eigen verbruik blijft
    pv_curt_cfg = inp.get('pv_curtailment', {})
    pv_curtailed_kwh = 0.0          # totaal verloren PV-productie (kWh)
    pv_curtailed_kwartieren = 0     # # kwartieren waarin curtailment actief was
    vermeden_kost_eur = 0.0         # wat injectie zonder curtailment zou hebben gekost (positief = besparing)
    pv_kw_origineel = list(pv_kw)   # bewaar zonder curtailment voor KPI

    # v1.16.0: met batterij beslist de LP over afremmen (opslaan gaat vóór afremmen) → geen voorafgaande cap.
    _batt_lp = (inp.get('batterij', {}).get('kwh', 0) or 0) > 0 and (inp.get('batterij', {}).get('kw', 0) or 0) > 0 and not bool(inp.get('geen_arbitrage', False))
    _lp_curt = bool(pv_curt_cfg.get('actief', False)) and _batt_lp and max(pv_kw) > 0
    if _lp_curt:
        log.info("PV-afremmen: met batterij beslist de LP (opslaan vóór afremmen) — geen cap vóór de LP")
    if pv_curt_cfg.get('actief', False) and max(pv_kw) > 0 and not _lp_curt:
        trigger = pv_curt_cfg.get('trigger_eur_mwh', 0.0)
        # v1.22.0: trigger_netto → afzetten zodra de NETTO injectiewaarde negatief is (spot − fee − injectie-nettarief < 0).
        if pv_curt_cfg.get('trigger_netto', False):
            try:
                _c = inp.get('contract', {}) or {}
                _jvc = float(_c.get('jaarverbruik_mwh', 0.0) or 0.0) or (sum(consumption_kw) * 0.25 / 1000.0 * 35040.0 / max(1, N))
                _pr = resolve_contract_pricing(_c, _jvc)
                _, _vIc = _lp_volume_kosten(inp.get('netbeheer', {}).get('tarieven', {}), _jvc)
                _fee = float(_pr.get('markdown_imb', 0.0)) if _pr.get('modus') == 'forfaitair' else float(_pr.get('markdown_dam', 0.0))   # v1.22.1: niet dubbel
                trigger = max(float(trigger or 0.0), _fee + float(_vIc))
            except Exception as _e:
                log.warning(f"trigger_netto niet bepaald ({_e}) — trigger blijft {trigger}")
        log.info(f"PV-curtailment actief (cap op verbruik) — trigger: spot < {trigger:.2f} €/MWh")
        for i in range(N):
            if spot_actual[i] < trigger:
                potentiele_injectie_kw = pv_kw[i] - consumption_kw[i]  # wat ZOU geïnjecteerd worden
                if potentiele_injectie_kw > 0:
                    # Cap op eigen verbruik: PV beperkt tot wat we zelf gebruiken
                    pv_kw[i] = consumption_kw[i]
                    pv_curtailed_kwh += potentiele_injectie_kw * 0.25
                    pv_curtailed_kwartieren += 1
                    # Vermeden kost: deze MWh zou tegen spot zijn geïnjecteerd
                    # Bij negatieve spot is dat een KOST → vermeden = positief
                    # injectie_kost = - injectie_kWh × spot/1000 (uit factuurlogica A8)
                    # Bij negatieve spot: -kWh × negative = positief (kost)
                    # Door curtailment vermijden we deze kost
                    vermeden_kost_eur += potentiele_injectie_kw * 0.25 * (-spot_actual[i]) / 1000.0
        if pv_curtailed_kwartieren > 0:
            log.info(f"  Curtailment toegepast op {pv_curtailed_kwartieren} kwartieren ({pv_curtailed_kwh/1000:.2f} MWh verloren productie, vermeden kost ~€{vermeden_kost_eur:.0f})")
        else:
            log.info("  Geen curtailment-momenten in deze periode (spot bleef altijd boven drempel)")

    # ---- Forecasts (D-1) ----
    sf = inp.get('forecast', {})
    spot_forecast = add_gaussian_noise(spot_actual, sf.get('sigma_da', 0), rng)
    # v1.7.1: sturing-modus 'geen arbitrage' (variant 1 van de 3-sturingen-KPI).
    # De batterij mag WEL zelfconsumptie + piekshaving doen, maar GEEN spot/IMB-
    # arbitrage. We voeden de LP een VLAKKE dispatch-prijs (= gemiddelde spot),
    # zodat er geen tijdsarbitrage-prikkel is. De FACTURATIE blijft op de echte
    # spot (spot_actual) rekenen. Zelfconsumptie blijft geprikkeld door de
    # markup/markdown-spread; piekshaving door de overschrijdings-penalty.
    geen_arbitrage = bool(inp.get('geen_arbitrage', False))
    if geen_arbitrage and spot_actual:
        _vlak = sum(spot_actual) / len(spot_actual)
        spot_forecast = [_vlak] * N
        log.info(f"geen_arbitrage-modus: vlakke dispatch-prijs {_vlak:.2f} €/MWh (enkel zelfconsumptie + piekshaving)")
    consumption_forecast = add_relative_noise(consumption_kw, sf.get('sigma_volume_verbruik_pct', 0), rng)
    pv_forecast = add_relative_noise(pv_kw, sf.get('sigma_volume_pv_pct', 0), rng)

    # v1.26.0: laagste haalbare toegangsvermogen met deze batterij (enkel op vraag van de wrapper run_simulation)
    _tv_pmin_out = None
    if inp.get('_tv_pmin_bereken'):
        try:
            _b0 = inp.get('batterij') or {}
            _load0 = [max(0.0, consumption_kw[i] - (pv_kw[i] if i < len(pv_kw) else 0.0)) for i in range(N)]
            _tv_pmin_out = {'p_min_kw': round(_tv_pmin_kw(_load0, float(_b0.get('kw', 0) or 0), float(_b0.get('kwh', 0) or 0),
                                                          float(_b0.get('dod_pct', 90) or 90), float(_b0.get('rte_pct', 90) or 90)), 1),
                            'p_nat_kw': round(max(_load0) if _load0 else 0.0, 1)}
        except Exception as _e:
            log.warning(f"tv-pmin niet bepaald: {_e}")

    # ---- Cyclus-kost ----
    batt = inp['batterij']
    max_cycli = batt.get('max_cycli', 8000)
    dod = batt['dod_pct'] / 100.0 if batt['dod_pct'] > 1.5 else batt['dod_pct']
    if batt['kwh'] > 0 and dod > 0 and max_cycli > 0:
        cyclus_kost = batt['capex_eur'] / (max_cycli * dod * batt['kwh'])
    else:
        cyclus_kost = 0.0
    # v1.22.0: expliciete degradatiekost (€/MWh ontladen) wint van de capex-afleiding (EK-modus voorzichtig/volledig).
    _ckm = batt.get('cyclus_kost_eur_mwh', None)
    if _ckm is not None:
        try:
            cyclus_kost = max(0.0, float(_ckm)) / 1000.0
        except (TypeError, ValueError):
            pass
    log.info(f"Cyclus-kost: €{cyclus_kost:.4f}/kWh ontladen")
    # v1.16.0: volledige marginale afname-/injectiekost in de LP (tarieven uit inp['netbeheer']).
    try:
        _jv = float(inp['contract'].get('jaarverbruik_mwh', 0.0) or 0.0) or (sum(consumption_kw) * 0.25 / 1000.0 * 35040.0 / max(1, N))
        _vA, _vI = _lp_volume_kosten(inp.get('netbeheer', {}).get('tarieven', {}), _jv)
    except Exception as _e:
        _vA, _vI = 0.0, 0.0
        log.warning(f"LP-volumekosten niet bepaald: {_e}")
    inp['contract'] = dict(inp['contract'], _lp_vol_afn=_vA, _lp_vol_inj=_vI, _lp_pv_curt=_lp_curt)
    # v1.32.0: tijdsafhankelijk proportioneel nettarief → per kwartier van de sim-periode (uur van de timestamp)
    _tou_l = _tou_lijst(inp.get('netbeheer', {}).get('tarieven', {}))
    _TOU_ALL = [_tou_l[_ts.hour] for _ts in sim_timestamps] if (_tou_l and len(sim_timestamps) == N) else None
    def _c_tou(_c, _i0, _i1):
        return dict(_c, _lp_tou=_TOU_ALL[_i0:_i1]) if _TOU_ALL else _c
    if _TOU_ALL:
        log.info(f"TOU-nettarief actief: {min(_tou_l):.1f}–{max(_tou_l):.1f} €/MWh per uur")
    log.info(f"LP-volumekosten: afname +{_vA:.1f} €/MWh, injectie −{_vI:.1f} €/MWh (netkost kWh + heffingen + accijns) · afremmen in LP: {_lp_curt}")
    _pv_curt_arb_all = []   # v1.16.0
    _mt_lp_maanden = 0      # v1.26.0: maanden waarin de LP met het maximumtarief stuurde

    # ---- LP per dag ----
    log.info("LP-dispatch starten (per dag, 96 kwartieren)…")
    nom_grid_in_all  = []  # v1.5 stacked: DAM-nominatie afname
    nom_grid_out_all = []  # v1.5 stacked: DAM-nominatie injectie
    soc_kwh = batt['kwh'] * dod * 0.5  # start halfvol
    grid_in_all = []
    grid_out_all = []
    soc_all = [soc_kwh]
    p_dis_all = []
    p_ch_all = []
    over_afn_zacht_all = []
    over_afn_hard_all = []
    over_inj_zacht_all = []
    over_inj_hard_all = []

    n_dagen = N // 96
    
    # === BSP CONFIG ===
    # Optie E: forecast-met-ruis als nominatie + flex
    bsp_cfg = inp.get('bsp', {})
    bsp_actief = bsp_cfg.get('actief', False)
    stacked_modus = bsp_cfg.get('stacked', False) and batt.get('kwh', 0) > 0 and not bsp_actief
    # v1.7.1: in geen_arbitrage-modus dwingen we de plain lp_dispatch_day af
    # (geen stacked DAM+IMB-arbitrage, geen BSP). Samen met de vlakke dispatch-
    # prijs hierboven levert dit een batterij die enkel zelfconsumeert + piekshaaft.
    if geen_arbitrage:
        stacked_modus = False
        bsp_actief = False

    # v1.11: BASE arbitrage-case (sturing) piek-bewust maken. De maand-arbitrage-LP
    # (lp_dispatch_month_arb) doet spot-arbitrage + piekshaving + zelfconsumptie op
    # kalendermaand-niveau. Ze vervangt de per-dag stacked-dispatch voor de base case
    # (piekshaving vereist maand-scope). Vlag piekshaving_arbitrage default aan; op
    # False valt de sturing terug op de legacy per-dag stacked-LP (geen piekshaving).
    _piek_arb = bool(inp.get('piekshaving_arbitrage', True))
    if _piek_arb and not bsp_actief and not geen_arbitrage and batt['kwh'] > 0 and batt['kw'] > 0:
        stacked_modus = False  # maand-arbitrage supersedes per-dag stacked

    # === SNELLE PAD 1: geen batterij EN geen PV → geen LP nodig ===
    skip_lp = (batt['kwh'] <= 0 or batt['kw'] <= 0) and (max(pv_kw) if pv_kw else 0) <= 0
    # === SNELLE PAD 2: geen batterij MAAR wel PV → geen LP nodig (PV is passief) ===
    pv_only = (batt['kwh'] <= 0 or batt['kw'] <= 0) and (max(pv_kw) if pv_kw else 0) > 0
    
    # BSP-modus heeft altijd LP nodig — overschrijf snelle paden
    if bsp_actief and (max(pv_kw) > 0 or batt['kwh'] > 0):
        skip_lp = False
        pv_only = False

    # Initialiseer BSP-storage (gebruikt zelfs als BSP niet actief, voor consistente structuur)
    nom_dam_kw_all = []
    dev_kw_all = []
    nom_eff_afn_kw_all = []
    nom_eff_inj_kw_all = []
    pv_curtailed_kw_bsp_all = []
    bsp_imb_afname_eur = 0.0
    bsp_imb_injectie_eur = 0.0

    # v1.6 lp_diagnostics tellers (wijziging G)
    lp_optimal_count = 0
    lp_retry1_count = 0
    lp_retry2_count = 0
    lp_verloren_dagen = []  # lijst van ISO-datums waar dag overgeslagen werd
    # v1.7 lp_diagnostics tellers maand-niveau (BSP-modus draait nu per maand)
    lp_optimal_maanden = 0
    lp_retry1_maanden = 0
    lp_retry2_maanden = 0
    lp_feasibility_maanden = []  # v1.8: maanden opgelost via haalbaar-dispatch (fysieke cap overschreden)
    lp_verloren_maanden = []  # lijst van YYYY-MM strings waar maand overgeslagen werd
    
    if skip_lp:
        log.info("Geen batterij/PV — LP wordt overgeslagen (snelle pad)")
        zacht_afn = inp['aansluiting'].get('max_afname_kw_zacht', float('inf'))
        hard_afn = inp['aansluiting'].get('max_afname_kw_hard', float('inf'))
        for t in range(N):
            cons_kw = consumption_kw[t]
            grid_in_all.append(cons_kw)
            grid_out_all.append(0.0)
            p_dis_all.append(0.0)
            p_ch_all.append(0.0)
            soc_all.append(0.0)
            over_afn_zacht_all.append(max(0, cons_kw - zacht_afn))
            over_afn_hard_all.append(max(0, cons_kw - hard_afn))
            over_inj_zacht_all.append(0.0)
            over_inj_hard_all.append(0.0)
    elif pv_only or geen_arbitrage:
        # v1.8.5: variant 1 (geen_arbitrage) = GEEN sturing → batterij idle,
        # zuiver passieve dispatch. grid_in = max(verbruik − PV, 0) mag boven het
        # toegangsvermogen (overschrijding wordt geregistreerd + gefactureerd),
        # want zonder sturing wordt er niets afgevlakt.
        log.info("Passieve dispatch (geen sturing / PV zonder batterij) — batterij idle")
        # PV gaat eerst naar zelfconsumptie, overschot naar net (injectie)
        zacht_afn = inp['aansluiting'].get('max_afname_kw_zacht', float('inf'))
        hard_afn = inp['aansluiting'].get('max_afname_kw_hard', float('inf'))
        zacht_inj = inp['aansluiting'].get('max_injectie_kw_zacht', float('inf'))
        hard_inj = inp['aansluiting'].get('max_injectie_kw_hard', float('inf'))
        # v1.29.0: begrenzen in de passieve dispatch ENKEL als de cabine opgegeven is (server 15.473.0: aansluiting.cabine_kva > 0)
        #   — zonder cabine blijft het oude gedrag (gemeten injectie bestaande PV ongemoeid, ook bij een kleine omvormer-schatting).
        _cab_grens = float(inp['aansluiting'].get('cabine_kva', 0) or 0) > 0
        _inj_grens = hard_inj if _cab_grens else float('inf')
        # v1.19.0 (Johan 24-10): optioneel ZELFCONSUMPTIE ZONDER STURING (inp['zelfconsumptie_dom'], enkel het klantrapport-
        #   scenario «installatie zonder spotsturing»): de batterij laadt met het PV-overschot (ook bestaande PV uit het gemeten
        #   injectieprofiel) en ontlaadt bij afname — geen prijs, geen netladen. Zo toont de factuur «geen» de echte
        #   zelfconsumptiewinst i.p.v. een idle batterij (= niets doen).
        _zc_dom = bool(inp.get('zelfconsumptie_dom', False)) and geen_arbitrage and (batt.get('kwh', 0) or 0) > 0 and (batt.get('kw', 0) or 0) > 0
        if _zc_dom:
            _dod = batt['dod_pct'] / 100.0 if batt.get('dod_pct', 90) > 1.5 else batt.get('dod_pct', 0.9)
            _rte = batt['rte_pct'] / 100.0 if batt.get('rte_pct', 90) > 1.5 else batt.get('rte_pct', 0.9)
            _eta = math.sqrt(_rte) if _rte > 0 else 1.0
            _soc_max = batt['kwh'] * _dod
            _soc = 0.0
            _kwb = batt['kw']
            log.info(f"Zelfconsumptie zonder sturing: batterij {batt['kw']} kW / {batt['kwh']} kWh laadt enkel met PV-overschot")
        for t in range(N):
            cons_kw = consumption_kw[t]
            pv_t = pv_kw[t]
            netto = cons_kw - pv_t  # > 0 = afname, < 0 = injectie
            if _zc_dom:
                _ch = 0.0; _dis = 0.0
                if netto < 0:
                    _ch = min(_kwb, -netto, max(0.0, (_soc_max - _soc) / (_eta * 0.25)))
                    _soc += _eta * _ch * 0.25
                    netto += _ch
                elif netto > 0:
                    _dis = min(_kwb, netto, max(0.0, _soc * _eta / 0.25))
                    _soc -= (_dis / _eta) * 0.25
                    netto -= _dis
                _soc = min(max(_soc, 0.0), _soc_max)
                if netto >= 0:
                    grid_in_all.append(netto); grid_out_all.append(0.0)
                    over_afn_zacht_all.append(max(0, netto - zacht_afn)); over_afn_hard_all.append(max(0, netto - hard_afn))
                    over_inj_zacht_all.append(0.0); over_inj_hard_all.append(0.0)
                    _pv_curt_arb_all.append(0.0)   # v1.29.0
                else:
                    injectie = -netto
                    # v1.29.0: injectie fysiek begrensd (cabine) → overschot boven de grens = afgeremde PV
                    _cut = max(0.0, injectie - _inj_grens) if _inj_grens < 1e8 else 0.0
                    injectie -= _cut
                    _pv_curt_arb_all.append(_cut)
                    grid_in_all.append(0.0); grid_out_all.append(injectie)
                    over_afn_zacht_all.append(0.0); over_afn_hard_all.append(0.0)
                    over_inj_zacht_all.append(max(0, injectie - zacht_inj)); over_inj_hard_all.append(max(0, injectie - hard_inj))
                p_dis_all.append(_dis); p_ch_all.append(_ch); soc_all.append(_soc)
                continue
            if netto >= 0:
                grid_in_all.append(netto)
                grid_out_all.append(0.0)
                over_afn_zacht_all.append(max(0, netto - zacht_afn))
                over_afn_hard_all.append(max(0, netto - hard_afn))
                over_inj_zacht_all.append(0.0)
                over_inj_hard_all.append(0.0)
                _pv_curt_arb_all.append(0.0)   # v1.29.0
            else:
                injectie = -netto
                # v1.29.0 (Johan 25-11, Demasure): injectie fysiek begrensd (cabine) → overschot boven de grens = afgeremde PV
                _cut = max(0.0, injectie - _inj_grens) if _inj_grens < 1e8 else 0.0
                injectie -= _cut
                _pv_curt_arb_all.append(_cut)
                grid_in_all.append(0.0)
                grid_out_all.append(injectie)
                over_afn_zacht_all.append(0.0)
                over_afn_hard_all.append(0.0)
                over_inj_zacht_all.append(max(0, injectie - zacht_inj))
                over_inj_hard_all.append(max(0, injectie - hard_inj))
            p_dis_all.append(0.0)
            p_ch_all.append(0.0)
            soc_all.append(0.0)
    else:
        # === STANDAARD LP-PAD (batterij of BSP-modus) ===
        if bsp_actief:
            # BSP-modus v1.7: gebruik lp_dispatch_month_bsp (één LP per kalendermaand).
            # Voegt Groep B/D capaciteit-kost toe aan objective via monthly_peak-variabele,
            # zodat LP economisch optimale balans kiest tussen BSP-arbitrage-winst en
            # maandpiek-kost. SoC casadeert nu per kalendermaand (was: per dag).
            log.info("BSP-modus actief (v1.7 maand-LP) — Groep B-kost in objective via monthly_peak")
            pv_curt_allowed = bsp_cfg.get('pv_curtailment_allowed', True)
            # Capture rate: hoeveel paper-deviation toelaten per dag als % van werkelijk dagvolume.
            # Default 1.8% = gekalibreerd tegen externe simulator op rolling 12m slager 200MWh + 125 kWp.
            # In productie kan deze worden bijgesteld via 'forecast_modus' (conservatief/realistic/optimistisch).
            forecast_modus = bsp_cfg.get('forecast_modus', 'realistic')
            modus_multiplier = {
                'conservatief': 0.67,   # -33% van realistic
                'realistic': 1.0,
                'optimistisch': 1.5,    # +50% van realistic
            }.get(forecast_modus, 1.0)
            paper_capture_rate = bsp_cfg.get('paper_capture_rate', 0.018) * modus_multiplier
            log.info(f"BSP capture rate: {paper_capture_rate*100:.1f}% ({forecast_modus} × {modus_multiplier})")

            # v1.7: bepaal kalendermaand-grenzen op basis van sim_timestamps.
            # Een "maand-blok" is een aaneengesloten reeks kwartieren waarvan
            # alle ts.month gelijk zijn (zodat een maand-grens overgang in januari
            # van het volgende jaar ook correct wordt herkend).
            maand_grenzen = []  # lijst van (i0, i1, year, month)
            if sim_timestamps:
                _start = 0
                _cur_year = sim_timestamps[0].year
                _cur_month = sim_timestamps[0].month
                for _i, _ts in enumerate(sim_timestamps):
                    if _ts.year != _cur_year or _ts.month != _cur_month:
                        maand_grenzen.append((_start, _i, _cur_year, _cur_month))
                        _start = _i
                        _cur_year = _ts.year
                        _cur_month = _ts.month
                maand_grenzen.append((_start, N, _cur_year, _cur_month))
            n_maanden_bsp = len(maand_grenzen)
            log.info(f"BSP: {n_maanden_bsp} kalendermaand-blokken te verwerken")

            _netbeheer_tarieven = inp.get('netbeheer', {}).get('tarieven', {})

            for _midx, (i0, i1, _yr, _mo) in enumerate(maand_grenzen):
                _H_maand = i1 - i0
                if _H_maand <= 0:
                    continue
                _n_dagen_maand = max(1, _H_maand // 96)
                _mt_b = (not inp.get('_mt_lp_uit')) and _mt_maand_regime(_netbeheer_tarieven, _contract_kw_van(inp['aansluiting']), consumption_kw[i0:i1], pv_kw[i0:i1])   # v1.26.0
                if _mt_b:
                    _mt_lp_maanden += 1
                _c_mb, _t_mb = _mt_lp_inputs(inp['contract'], _netbeheer_tarieven, _mt_b)

                result = lp_dispatch_month_bsp(
                    consumption_kw=consumption_kw[i0:i1],
                    pv_kw=pv_kw[i0:i1],
                    spot_eur_mwh=spot_actual[i0:i1],   # DAM perfect (D-1 bekend)
                    imb_eur_mwh=imb_actual[i0:i1],     # IMB PERFECT FORESIGHT
                    soc_start_kwh=soc_kwh,
                    batterij=batt,
                    aansluiting=inp['aansluiting'],
                    contract=_c_tou(_c_mb, i0, i1),
                    cyclus_kost_eur_per_kwh=cyclus_kost,
                    paper_capture_rate=paper_capture_rate,
                    pv_curtailment_allowed=pv_curt_allowed,
                    netbeheer_tarieven=_t_mb,
                    consumption_forecast_kw=consumption_forecast[i0:i1],
                    pv_forecast_kw=pv_forecast[i0:i1],
                    ev_load_kw=(_ev_load[i0:i1] if '_ev_load' in dir() and _ev_load else None),   # v1.11.3: tekort-slack
                    dc_bus_kw=(_dc_bus_kw[i0:i1] if _dc_bus_kw else None),   # v1.34.0
                )

                # v1.7 lp_diagnostics: maand-niveau tellers + dagen-aggregaat
                _retry = result.get('retry_level', 0)
                _maand_label = f"{_yr:04d}-{_mo:02d}"
                if _retry == 0:
                    lp_optimal_maanden += 1
                    lp_optimal_count += _n_dagen_maand
                elif _retry == 1:
                    lp_retry1_maanden += 1
                    lp_retry1_count += _n_dagen_maand
                elif _retry == 2:
                    lp_retry2_maanden += 1
                    lp_retry2_count += _n_dagen_maand
                elif _retry == 3:
                    # v1.8 Niveau 3: maand opgelost via HAALBAAR dispatch (de last
                    # wordt bediend; fysieke aansluiting is overschreden). Maand is
                    # NIET verloren — de overschrijding komt via over_afn_hard naar
                    # boven als waarschuwing.
                    lp_feasibility_maanden.append(_maand_label)
                else:
                    # Niveau 4 (noodval): maand overgeslagen — alle dagen verloren
                    lp_verloren_maanden.append(_maand_label)
                    for _d in range(_n_dagen_maand):
                        _idx = i0 + _d * 96
                        if _idx < N:
                            lp_verloren_dagen.append(sim_timestamps[_idx].date().isoformat())

                grid_in_all.extend(result['grid_in'])
                grid_out_all.extend(result['grid_out'])
                p_dis_all.extend(result['p_discharge'])
                p_ch_all.extend(result['p_charge'])
                soc_all.extend(result['soc'][1:])
                # SoC-cascade sanity check (v1.6 wijziging F, behouden in v1.7)
                _new_soc = result['soc'][-1] if result['soc'] else None
                _soc_max = batt['kwh'] * dod
                if _new_soc is None or _new_soc < -0.01 or _new_soc > _soc_max + 0.01:
                    log.warning(
                        f"SoC cascade-defect maand {_maand_label}: soc[-1]={_new_soc}, reset naar 0.5 × soc_max"
                    )
                    _new_soc = _soc_max * 0.5
                soc_kwh = max(0.0, min(_soc_max, _new_soc))
                over_afn_zacht_all.extend(result['over_afn_zacht'])
                over_afn_hard_all.extend(result['over_afn_hard'])
                over_inj_zacht_all.extend(result['over_inj_zacht'])
                over_inj_hard_all.extend(result['over_inj_hard'])
                # BSP-specifieke output
                nom_dam_kw_all.extend(result['nom_dam_kw'])
                dev_kw_all.extend(result['dev_kw'])
                nom_eff_afn_kw_all.extend(result['nom_eff_afn_kw'])
                nom_eff_inj_kw_all.extend(result['nom_eff_inj_kw'])
                pv_curtailed_kw_bsp_all.extend(result['pv_curtailed_kw'])

                _mp = result.get('monthly_peak_kw', 0.0)
                log.info(
                    f"  BSP-maand {_maand_label} ({_n_dagen_maand} dagen) klaar: "
                    f"monthly_peak={_mp:.1f} kW, status={result.get('lp_status', '?')}"
                )
        elif stacked_modus:
            # v1.5 stacked DAM+IMB-arbitrage: per-dag LP (nominatie op DAM,
            # deviatie op IMB). Blijft per-dag (geen maandpiek-term).
            for d in range(n_dagen):
                i0 = d * 96
                i1 = i0 + 96
                result = lp_dispatch_day_stacked(
                    consumption_forecast[i0:i1],
                    pv_forecast[i0:i1],
                    spot_forecast[i0:i1],
                    imb_actual[i0:i1],
                    soc_kwh,
                    batt,
                    inp['aansluiting'],
                    _c_tou(inp['contract'], i0, i1),
                    cyclus_kost,
                    dc_bus_kw=(_dc_bus_kw[i0:i1] if _dc_bus_kw else None),   # v1.34.0
                )
                nom_grid_in_all.extend(result['nom_grid_in'])
                nom_grid_out_all.extend(result['nom_grid_out'])
                grid_in_all.extend(result['grid_in'])
                grid_out_all.extend(result['grid_out'])
                p_dis_all.extend(result['p_discharge'])
                p_ch_all.extend(result['p_charge'])
                soc_all.extend(result['soc'][1:])
                _new_soc = result['soc'][-1] if result['soc'] else None
                _soc_max = batt['kwh'] * dod
                if _new_soc is None or _new_soc < -0.01 or _new_soc > _soc_max + 0.01:
                    log.warning(
                        f"SoC cascade-defect dag {d}: soc[-1]={_new_soc}, reset naar 0.5 × soc_max"
                    )
                    _new_soc = _soc_max * 0.5
                soc_kwh = max(0.0, min(_soc_max, _new_soc))
                _lp_status = result.get('lp_status', 'Optimal')
                if _lp_status == 'Optimal':
                    lp_optimal_count += 1
                else:
                    lp_verloren_dagen.append(sim_timestamps[i0].date().isoformat())
                over_afn_zacht_all.extend(result['over_afn_zacht'])
                over_afn_hard_all.extend(result['over_afn_hard'])
                over_inj_zacht_all.extend(result['over_inj_zacht'])
                over_inj_hard_all.extend(result['over_inj_hard'])
                if (d + 1) % 30 == 0:
                    log.info(f"  LP-dispatch (stacked) dag {d+1}/{n_dagen}…")
        else:
            # === v1.11: BASE 'sturing' = maand-niveau spot-arbitrage MET piekshaving ===
            # Per kalendermaand één LP (lp_dispatch_month_arb) i.p.v. per dag. Dit
            # brengt piekshaving (maandpiek-term) + cross-dag-zelfconsumptie in de
            # base case A, zonder onbalans/nominatie. SoC cascadeert per maand.
            _netbeheer_arb = inp.get('netbeheer', {}).get('tarieven', {})
            _mgrenzen = []
            if sim_timestamps:
                _st = 0
                _cy = sim_timestamps[0].year
                _cm = sim_timestamps[0].month
                for _i, _ts in enumerate(sim_timestamps):
                    if _ts.year != _cy or _ts.month != _cm:
                        _mgrenzen.append((_st, _i))
                        _st = _i
                        _cy = _ts.year
                        _cm = _ts.month
                _mgrenzen.append((_st, N))
            else:
                _mgrenzen = [(0, N)]
            log.info(f"Base sturing (arbitrage): {len(_mgrenzen)} kalendermaand-LP('s) met piekshaving")
            for (i0, i1) in _mgrenzen:
                _Hm = i1 - i0
                if _Hm <= 0:
                    continue
                _nd = max(1, _Hm // 96)
                _mt_b = (not inp.get('_mt_lp_uit')) and _mt_maand_regime(_netbeheer_arb, _contract_kw_van(inp['aansluiting']), consumption_kw[i0:i1], pv_kw[i0:i1])   # v1.26.0
                if _mt_b:
                    _mt_lp_maanden += 1
                _c_m, _t_m = _mt_lp_inputs(inp['contract'], _netbeheer_arb, _mt_b)
                result = lp_dispatch_month_arb(
                    consumption_forecast[i0:i1],
                    pv_forecast[i0:i1],
                    spot_forecast[i0:i1],
                    soc_kwh,
                    batt,
                    inp['aansluiting'],
                    _c_tou(_c_m, i0, i1),
                    cyclus_kost,
                    _t_m,
                    imb_eur_mwh=None,
                    ev_load_kw=(_ev_load[i0:i1] if '_ev_load' in dir() and _ev_load else None),   # v1.11.2: tekort-slack op het EV-deel
                    dc_bus_kw=(_dc_bus_kw[i0:i1] if _dc_bus_kw else None),   # v1.34.0
                )
                grid_in_all.extend(result['grid_in'])
                grid_out_all.extend(result['grid_out'])
                p_dis_all.extend(result['p_discharge'])
                p_ch_all.extend(result['p_charge'])
                _pv_curt_arb_all.extend(result.get('pv_curtailed_kw') or [0.0] * (i1 - i0))   # v1.16.0
                soc_all.extend(result['soc'][1:])
                _new_soc = result['soc'][-1] if result['soc'] else None
                _soc_max = batt['kwh'] * dod
                if _new_soc is None or _new_soc < -0.01 or _new_soc > _soc_max + 0.01:
                    log.warning(
                        f"SoC cascade-defect maand-arb [{i0}:{i1}]: soc[-1]={_new_soc}, reset naar 0.5 × soc_max"
                    )
                    _new_soc = _soc_max * 0.5
                soc_kwh = max(0.0, min(_soc_max, _new_soc))
                _lp_status = result.get('lp_status', 'Optimal')
                if _lp_status == 'Optimal':
                    lp_optimal_count += _nd
                else:
                    for _d in range(_nd):
                        _idx = i0 + _d * 96
                        if _idx < N:
                            lp_verloren_dagen.append(sim_timestamps[_idx].date().isoformat())
                over_afn_zacht_all.extend(result['over_afn_zacht'])
                over_afn_hard_all.extend(result['over_afn_hard'])
                over_inj_zacht_all.extend(result['over_inj_zacht'])
                over_inj_hard_all.extend(result['over_inj_hard'])
                _mp = result.get('monthly_peak', 0.0)
                log.info(
                    f"  Arbitrage-maand [{i0}:{i1}] ({_nd} dagen) klaar: "
                    f"monthly_peak={_mp:.1f} kW, status={_lp_status}"
                )

    log.info(
        f"LP-dispatch klaar: {n_dagen} dagen, eind-SoC = {soc_kwh:.1f} kWh "
        f"(optimal={lp_optimal_count}, retry1={lp_retry1_count}, "
        f"retry2={lp_retry2_count}, verloren={len(lp_verloren_dagen)}) "
        f"| maand-niveau (BSP): optimal_m={lp_optimal_maanden}, retry1_m={lp_retry1_maanden}, "
        f"retry2_m={lp_retry2_maanden}, feasibility_m={len(lp_feasibility_maanden)}, "
        f"verloren_m={len(lp_verloren_maanden)}"
    )

    # ---- Werkelijke factuur (met werkelijke spot/imb, niet forecast) ----
    log.info("Jaarfactuur berekenen…")
    contract_for_factuur = dict(inp['contract'])
    
    # Bouw nominatie-arrays voor BSP-modus.
    # Optie E zonder ruis (eerste versie): nom_afn = max(consumption - pv, 0), nom_inj = max(pv - consumption, 0)
    # Dat is de "verwachte fysieke positie" zonder LP-flex. LP heeft consumption/pv niet aangepast,
    # alleen via curtail/batterij. Dus nominatie ≠ werkelijk netto-volume.
    # Sigma-ruis op consumption/pv komt in milestone 2C.
    nom_afn_arr = None
    nom_inj_arr = None
    # v1.5 Stacked: nominatie = DAM-geoptimaliseerde dispatch
    # Deviatie = werkelijk (IMB) - nominatie (DAM) → IMB-spread gecapteerd
    # v1.5 Stacked: IMB-factor automatisch gekalibreerd op batterijvermogen/aansluiting
    # factor = 1.0984 - 0.328 * (batt_kw / max_afname_kw)
    # Gekalibreerd op ref: bess50 (+3.3%), bess100 (-3.1%), bess200 (~0%)
    _batt_kw = batt.get('kw', 0)
    _aansluiting_kw = inp['aansluiting'].get('max_afname_kw_hard', 80.0)
    _ratio = _batt_kw / _aansluiting_kw if _aansluiting_kw > 0 else 0.0
    # Kwadratische kalibratie op ref (bess50/100/200 met ref capex):
    _default_factor = max(0.5, min(1.0, 1.4038 - 1.5732 * _ratio + 0.8731 * _ratio ** 2))
    stacked_imb_factor = bsp_cfg.get('stacked_imb_factor', _default_factor)
    if stacked_modus:
        log.info(f"  Stacked IMB factor: {stacked_imb_factor:.3f} "
                 f"(ratio={_ratio:.2f}, auto={_default_factor:.3f})")
    imb_actual_stacked = [
        spot_actual[i] + stacked_imb_factor * (imb_actual[i] - spot_actual[i])
        for i in range(N)
    ] if stacked_imb_factor != 1.0 else imb_actual
    if stacked_modus and nom_grid_in_all:
        nom_afn_arr = nom_grid_in_all
        nom_inj_arr = nom_grid_out_all
        log.info(f"  Stacked nominatie (DAM-LP): "
                 f"{sum(nom_afn_arr)*0.25/1000:.1f} MWh afname / "
                 f"{sum(nom_inj_arr)*0.25/1000:.1f} MWh injectie")
    if bsp_actief:
        contract_for_factuur['modus'] = 'passthrough'
        # v1.14.4 (Johan 30-09): ONBALANS ENKEL OP FYSIEKE FLEX (batterij-doorzet +
        # injectie-modulatie), NOOIT op de fabriekslast. De factuur-nominatie is NIET
        # meer de LP-paper-nominatie (nom_eff = forecast + spec_dev/paper-capture), maar
        # de PASSIEVE fysieke positie, zo gekozen dat de deviation die aan de imbalance-
        # prijs wordt afgerekend precies de fysieke sturing is:
        #   • AFNAME-kant: nom_afn = verbruik − (PV − curtailment) = de last na
        #     werkelijk PV-gebruik. Deviation grid_in − nom_afn = ENKEL de batterij
        #     (laden/ontladen). Zo wordt de fabriek NIET gemoduleerd en levert het
        #     wegkappen van PV om aan negatieve prijzen bij te kopen (consumptie-gaming)
        #     GEEN onbalans op. Zonder batterij ⇒ dev ≈ 0.
        #   • INJECTIE-kant: nom_inj = PV(ongecurtaild) − verbruik = de passieve injectie.
        #     Deviation grid_out − nom_inj = batterij + het wegkappen van injectie op
        #     ongunstige (negatieve) injectie-momenten = échte injectie-modulatie.
        # PV-only zonder batterij (bv. Gerresheimer, injectie ~1,4 MWh) ⇒ onbalans ≈ €0.
        # De LP-DISPATCH (fysieke stromen, batterij tegen IMB) blijft ongewijzigd; enkel
        # de settlement-basis verandert. Vervangt paper_capture_rate/forecast_modus/
        # spec_dev volledig voor de onbalans-boeking.
        _pvc = pv_curtailed_kw_bsp_all if (pv_curtailed_kw_bsp_all and len(pv_curtailed_kw_bsp_all) == N) else [0.0] * N
        nom_afn_arr = [max(consumption_kw[i] - (pv_kw[i] - _pvc[i]), 0.0) for i in range(N)]
        nom_inj_arr = [max(pv_kw[i] - consumption_kw[i], 0.0) for i in range(N)]
        log.info(f"  BSP fysieke-flex nominatie: nom_afn(last na PV) = {sum(nom_afn_arr)*0.25/1000:.1f} MWh, "
                 f"nom_inj(passief) = {sum(nom_inj_arr)*0.25/1000:.1f} MWh "
                 f"(dev = batterij-doorzet + injectie-modulatie)")

    # v1.6 wijziging J: gebruik heeft_lp_output i.p.v. heeft_batterij.
    # Reden: bij PV-only + BSP zonder BESS draait de LP wél (BSP-modus
    # overschrijft pv_only/skip_lp) maar grid_in/out komen dan uit de
    # LP-variabelen — niet uit een passieve reconstructie. De v1.5-logica
    # gebruikte enkel heeft_batterij waardoor de LP-output (incl pv_curt)
    # genegeerd werd voor PV+BSP-zonder-BESS scenarios.
    heeft_lp_output = not skip_lp
    if heeft_lp_output:
        # LP heeft fysieke stromen bepaald (incl pv_curt, batterij, BSP-flex)
        fysiek_grid_in  = list(grid_in_all)
        fysiek_grid_out = list(grid_out_all)
    else:
        # Echt passieve fallback (geen LP gedraaid: skip_lp pad)
        fysiek_grid_in  = [max(0.0, consumption_kw[i] - pv_kw[i]) for i in range(N)]
        fysiek_grid_out = [max(0.0, pv_kw[i] - consumption_kw[i]) for i in range(N)]

    # v1.18.0 (Johan 23-10): gelijktijdige afname + injectie binnen hetzelfde kwartier (enkel in de factuur, beide richtingen).
    _gelijk_kw = [0.0] * N
    _gl = inp.get('gelijktijdig') or {}
    try:
        _gprof = _gl.get('profiel_kwartier') or []
        _gvol = float(_gl.get('jaarvolume_mwh', 0) or 0)
        if _gprof and _gvol > 0 and len(_gprof) == 35040:
            _gk = _gvol * 1000.0
            for i, ts in enumerate(sim_timestamps):
                _gelijk_kw[i] = max(0.0, float(_gprof[quarter_index_in_year_2025(ts)] or 0.0)) * _gk * 4.0
    except Exception as _eg:
        log.warning(f"gelijktijdig-profiel genegeerd: {_eg}")
        _gelijk_kw = [0.0] * N
    _gelijk_mwh = sum(_gelijk_kw) * 0.25 / 1000.0
    if _gelijk_mwh > 0:
        log.info(f"Gelijktijdige afname/injectie binnen het kwartier: {_gelijk_mwh:.1f} MWh (factuur: afname én injectie)")
    _f_grid_in = [fysiek_grid_in[i] + _gelijk_kw[i] for i in range(N)] if _gelijk_mwh > 0 else fysiek_grid_in
    # v1.21.1 (Johan 28-10, Deca): met een gestuurde batterij bewaakt het EMS de AANSLUITING ook binnen het kwartier — de
    #   gelijktijdige afname mag de afname niet boven max(fysieke afname, max_afname_kw_hard) duwen (de batterij laadt dan
    #   wat minder). Zonder batterij/sturing ongewijzigd. (Deca: LP op 1.645 kW + gelijktijdig ± 57 kW → fictieve 1.702 kW.)
    try:
        _hard_g = float((inp.get('aansluiting') or {}).get('max_afname_kw_hard') or 0.0)
    except (TypeError, ValueError):
        _hard_g = 0.0
    if (_gelijk_mwh > 0 and 0.0 < _hard_g < 1e8 and (batt.get('kw', 0) or 0) > 0
            and not inp.get('geen_arbitrage', False)):
        _f_grid_in = [min(_f_grid_in[i], max(fysiek_grid_in[i], _hard_g)) for i in range(N)]
    _f_grid_out = [fysiek_grid_out[i] + _gelijk_kw[i] for i in range(N)] if _gelijk_mwh > 0 else fysiek_grid_out

    factuur = bereken_jaarfactuur(
        _f_grid_in,
        _f_grid_out,
        spot_actual,
        # IMB voor factuur: stacked gebruikt gefilterde IMB, BSP ook indien factor ingesteld
        imb_actual_stacked if (stacked_modus or bsp_actief) else imb_actual,
        sim_timestamps,
        contract_for_factuur,
        inp['netbeheer'],
        n_maanden=n_maanden_voor_factuur,
        nom_afn_kw_all=nom_afn_arr,
        nom_inj_kw_all=nom_inj_arr,
        effectief_jaarverbruik_voor_pricing=effectief_jaarverbruik_mwh,
        aansluiting=inp.get('aansluiting'),  # v1.6 wijziging K
        # v1.15.0: realistische piekafvlakking (opt-in, enkel met batterij)
        ref_grid_in_kw=([max(0.0, consumption_kw[i] - pv_kw[i]) + _gelijk_kw[i] for i in range(N)]
                        if (inp.get('piek_realisatie') is not None and (batt.get('kw', 0) or 0) > 0) else None),
        piek_realisatie=(inp.get('piek_realisatie') if (batt.get('kw', 0) or 0) > 0 else None),
    )
    if inp.get('btw_klant_pct'):   # v1.30.0: particulier → klantkost incl. btw
        factuur = _pas_btw_klant_toe(factuur, inp.get('btw_klant_pct'))

    # v1.16.0: PV die de LP afremde (maand-arbitrage of BSP) hoort niet bij de benutte PV → aftrekken + als afgeremd tellen.
    _lpc = _pv_curt_arb_all if len(_pv_curt_arb_all) == N else (pv_curtailed_kw_bsp_all if len(pv_curtailed_kw_bsp_all) == N else None)
    if _lpc and any(v > 1e-6 for v in _lpc):
        _c = [min(max(0.0, _lpc[i]), pv_kw[i]) for i in range(N)]
        pv_curtailed_kwh += sum(_c) * 0.25
        pv_curtailed_kwartieren += sum(1 for v in _c if v > 1e-3)
        pv_kw = [pv_kw[i] - _c[i] for i in range(N)]
        log.info(f"  LP-afremmen: {sum(_c)*0.25/1000:.2f} MWh PV afgeremd ({sum(1 for v in _c if v > 1e-3)} kwartieren)")

    # ---- KPI's ----
    pv_naar_eigen_verbruik = sum(min(consumption_kw[i], pv_kw[i]) * 0.25 / 1000.0 for i in range(N))
    totaal_verbruik_mwh = sum(consumption_kw) * 0.25 / 1000.0
    totaal_pv_mwh = sum(pv_kw) * 0.25 / 1000.0
    # Industriestandaard (v1.2: hersteld na verwisseling in v1.1):
    #   Zelfconsumptie  = % van PV-productie dat zelf wordt verbruikt (rest = injectie)
    #   Zelfvoorziening = % van verbruik dat door eigen PV wordt gedekt (rest = afname)
    pct_zelfconsumptie = (pv_naar_eigen_verbruik / totaal_pv_mwh * 100) if totaal_pv_mwh > 0 else 0
    pct_zelfvoorziening = (pv_naar_eigen_verbruik / totaal_verbruik_mwh * 100) if totaal_verbruik_mwh > 0 else 0

    aantal_overschr_zacht = sum(1 for v in over_afn_zacht_all if v > 0.01)
    aantal_overschr_hard = sum(1 for v in over_afn_hard_all if v > 0.01)
    max_overschr_zacht_kw = max(over_afn_zacht_all) if over_afn_zacht_all else 0
    max_overschr_hard_kw = max(over_afn_hard_all) if over_afn_hard_all else 0
    vereist_injectie_kw = max(grid_out_all) if grid_out_all else 0

    # Cycli verbruikt
    energie_ontladen_mwh = sum(p_dis_all) * 0.25 / 1000.0
    if _dc_bus_kw:   # v1.34.0: wat de batterij rechtstreeks aan de DC-lader levert, telt ook als ontlading (cycli)
        energie_ontladen_mwh += sum(_dc_bus_kw) * 0.25 / 1000.0
    cycli_verbruikt = energie_ontladen_mwh * 1000.0 / (batt['kwh'] * dod) if batt['kwh'] * dod > 0 else 0
    levensduur_jaren = max_cycli / cycli_verbruikt if cycli_verbruikt > 0 else 999

    # v1.10.1: BATTERIJ-BEWUSTE PV-ENERGIEBALANS via per-kwartier-routing (reconcilieert exact).
    # pv_kw = gebruikte PV (na curtailment); consumption_kw = volle last (gebouw + EV, zie ~regel 2637);
    # p_ch_all = batterij-laadvermogen per kwartier. Per kwartier: PV eerst naar de last (direct),
    # overschot naar de batterij (begrensd op laadvermogen), rest naar het net.
    #   pv_direct + pv_naar_batterij + pv_injectie = Σ pv_kw   →   + curtailment = bruto productie.
    _heeft_batt = batt['kwh'] > 0
    _pv_direct = 0.0
    _pv_naar_batt = 0.0
    _pv_injectie = 0.0
    # v1.10.2: split van het DIRECTE zelfverbruik over gebouw vs laadpleinen (naar rato van de last).
    _pv_naar_gebouw = 0.0
    _pv_naar_laadplein = 0.0
    # v1.14.5 (Johan): per-KALENDERMAAND-uitsplitsing van dezelfde routing (voor de energiebalans-bijlage in het
    #   klantrapport: staafdiagram positief = zelfconsumptie PV direct + via batterij, negatief = injectie).
    #   Bucket op sim_timestamps[i].month → kalendermaand jan..dec, ook bij een rolling12-venster.
    _m_pv_direct = [0.0] * 12
    _m_pv_batt   = [0.0] * 12
    _m_pv_inj    = [0.0] * 12
    _n_ts = len(sim_timestamps)
    if _load_gebouw_kw is None:
        _load_gebouw_kw = consumption_kw       # geen laadplein → alle last is gebouw
    _npch = len(p_ch_all)
    for i in range(N):
        _pvi = pv_kw[i]
        _lt = consumption_kw[i]                                            # volle last (gebouw + EV)
        _d = _lt if _lt < _pvi else _pvi                                   # min(last, pv) = direct
        _sur = _pvi - _d                                                   # PV-overschot (kW)
        _ch = p_ch_all[i] if (_heeft_batt and i < _npch) else 0.0
        _tb = _sur if _sur < _ch else _ch                                 # naar batterij (≤ laadvermogen)
        _e_d  = _d           * 0.25 / 1000.0
        _e_tb = _tb          * 0.25 / 1000.0
        _e_in = (_sur - _tb) * 0.25 / 1000.0
        _pv_direct    += _e_d
        _pv_naar_batt += _e_tb
        _pv_injectie  += _e_in
        _mi = (sim_timestamps[i].month - 1) if i < _n_ts else -1
        if 0 <= _mi < 12:
            _m_pv_direct[_mi] += _e_d
            _m_pv_batt[_mi]   += _e_tb
            _m_pv_inj[_mi]    += _e_in
        if _lt > 1e-9 and _d > 0.0:
            _lg = _load_gebouw_kw[i] if i < len(_load_gebouw_kw) else _lt
            _fg = _lg / _lt
            if _fg < 0.0: _fg = 0.0
            elif _fg > 1.0: _fg = 1.0
            _pv_naar_gebouw    += _d * _fg         * 0.25 / 1000.0
            _pv_naar_laadplein += _d * (1.0 - _fg) * 0.25 / 1000.0

    kpi = {
        'totaal_incl_btw': factuur['totaal_incl_btw'],
        'subtotaal_excl_btw': factuur['subtotaal_excl_btw'],
        'pct_zelfconsumptie': pct_zelfconsumptie,
        'pct_zelfvoorziening': pct_zelfvoorziening,
        'aantal_piek_overschrijdingen_zacht': aantal_overschr_zacht,
        'aantal_piek_overschrijdingen_hard': aantal_overschr_hard,
        'max_overschr_zacht_kw': max_overschr_zacht_kw,
        'max_overschr_hard_kw': max_overschr_hard_kw,
        'vereist_injectievermogen_kw': vereist_injectie_kw,
        'cycli_verbruikt': cycli_verbruikt,
        'gelijktijdig_mwh': _gelijk_mwh,   # v1.18.0: afname én injectie binnen hetzelfde kwartier (in de factuur bijgeteld)
        'levensduur_jaren': levensduur_jaren,
        'totaal_afname_mwh': totaal_verbruik_mwh,
        'totaal_pv_mwh': totaal_pv_mwh,
        # v1.2: expliciete PV-flow-velden zodat UI niet hoeft af te leiden
        # (pv_eigen_verbruik_mwh = directe zelfconsumptie; pv_injectie_mwh staat hieronder, v1.10.1)
        'pv_eigen_verbruik_mwh': pv_naar_eigen_verbruik,
        # v1.3: curtailment KPIs
        'pv_curtailed_mwh': pv_curtailed_kwh / 1000.0,
        'pv_curtailed_kwartieren': pv_curtailed_kwartieren,
        'cyclus_kost_eur_mwh': round(cyclus_kost * 1000.0, 2),   # v1.22.0: degradatiekost in de dispatch (€/MWh ontladen)
        'pv_potentiele_productie_mwh': sum(pv_kw_origineel) * 0.25 / 1000.0,
        'vermeden_injectie_kost_eur': vermeden_kost_eur,
        # v1.10.1: batterij-bewuste PV-energiebalans (per-kwartier-routing; somt exact op de productie).
        #   pv_direct + pv_naar_batterij + pv_injectie = totaal_pv_mwh (benut); + curtailment = bruto.
        'pv_direct_zelfverbruik_mwh': _pv_direct,
        'pv_naar_batterij_mwh': _pv_naar_batt,     # PV opgeslagen; komt later ×RTE terug als lokaal verbruik
        'pv_injectie_mwh': _pv_injectie,           # PV-overschot dat effectief naar het net gaat
        # v1.10.2: split van het directe zelfverbruik (gebouw vs laadpleinen) + aliassen voor het
        # financieel rapport (_frEnergie verwacht pv_naar_eigen_verbruik_mwh / pv_via_batterij_mwh /
        # pv_naar_gebouw_mwh / pv_naar_laadplein_mwh). pv_naar_gebouw + pv_naar_laadplein = pv_direct.
        'pv_naar_gebouw_mwh': _pv_naar_gebouw,
        'pv_naar_laadplein_mwh': _pv_naar_laadplein,
        'pv_naar_eigen_verbruik_mwh': _pv_direct,   # = totaal direct zelfverbruik (alias)
        'pv_via_batterij_mwh': _pv_naar_batt,       # alias van pv_naar_batterij_mwh voor het rapport
        'energie_ontladen_mwh': energie_ontladen_mwh,   # batterij-doorzet (voor batterij_doorzet_mwh)
        # v1.14.5 (Johan): per-kalendermaand PV-bestemming (MWh) — energiebalans-bijlage klantrapport.
        #   pv_direct[m] + pv_via_batt[m] + injectie[m] = PV-productie (benut) van die maand.
        'maand_energiebalans': {
            'pv_direct_mwh':   [round(x, 3) for x in _m_pv_direct],
            'pv_via_batt_mwh': [round(x, 3) for x in _m_pv_batt],
            'pv_injectie_mwh': [round(x, 3) for x in _m_pv_inj],
        },
        # Injectie-opbrengst (periode) — uit de factuur, zodat de UI één helder cijfer heeft.
        'injectie_energie_opbrengst_eur': factuur.get('injectie_energie_opbrengst_eur', 0.0),
        'injectie_netkost_eur': factuur.get('injectie_netkost_eur', 0.0),
        'injectie_opbrengst_eur': factuur.get('injectie_opbrengst_eur', 0.0),
        # Fysieke netto grid-flows:
        # - Zonder batterij: consumption - pv geeft exacte fysieke stromen
        # - Met batterij: LP-variabelen zijn de fysieke stromen (batterij wijzigt grid_in/out)
        'totaal_grid_in_mwh': (
            sum(max(0.0, consumption_kw[i] - pv_kw[i]) for i in range(N)) * 0.25 / 1000.0
            if batt['kwh'] <= 0
            else sum(max(0.0, grid_in_all[i] - grid_out_all[i]) for i in range(N)) * 0.25 / 1000.0
        ),
        'totaal_grid_out_mwh': (
            sum(max(0.0, pv_kw[i] - consumption_kw[i]) for i in range(N)) * 0.25 / 1000.0
            if batt['kwh'] <= 0
            else sum(max(0.0, grid_out_all[i] - grid_in_all[i]) for i in range(N)) * 0.25 / 1000.0
        ),
    }

    log.info(f"Totaal: €{kpi['totaal_incl_btw']:.0f} | zelfconsumptie {pct_zelfconsumptie:.1f}% | overschr zacht/hard: {aantal_overschr_zacht}/{aantal_overschr_hard}")

    # ---- Maandstaten ----
    maandstaten = []
    for m in range(12):
        if m < len(factuur['maand_mwh_afname']):
            maandstaten.append({
                'maand': m + 1,
                'afname_mwh': factuur['maand_mwh_afname'][m],
                'injectie_mwh': factuur['maand_mwh_injectie'][m],
            })

    # ---- Output JSON ----
    output = {
        'jaarfactuur': {
            'groepen': factuur['groepen'],
            'subtotaal_excl_btw': factuur['subtotaal_excl_btw'],
            'btw_bedrag': factuur['btw_bedrag'],
            'totaal_incl_btw': factuur['totaal_incl_btw'],
            'btw_klant_pct': factuur.get('btw_klant_pct', 0.0),            # v1.30.0
            'subtotaal_zonder_btw': factuur.get('subtotaal_zonder_btw', factuur['subtotaal_excl_btw']),   # v1.30.0
            'maandpieken_afname_kw': factuur['maandpieken_afname_kw'],
            'maandpieken_injectie_kw': factuur['maandpieken_injectie_kw'],
            'toegangsvermogen_kw': factuur['toegangsvermogen_kw'],
            'jaarpiek_afname_kw': factuur['jaarpiek_afname_kw'],
            'maandpieken_afname_lp_kw': factuur.get('maandpieken_afname_lp_kw'),   # v1.20.1: fysieke LP-pieken (vóór piek-realisatie) → verzwaring-toets server
            # v1.6 wijziging L: nieuwe velden
            'jaarpiek_injectie_kw': factuur['jaarpiek_injectie_kw'],
            'winterpiek_afname_kw': factuur['winterpiek_afname_kw'],
        },
        'kpi': kpi,
        'waarschuwing': _edge_case_waarschuwing,
        'laadplein': {
            'aantal_pleinen': len(_lp_prep['pleinen']),
            'ev_last_mwh': round(_ev_mwh, 3),
            'bestaand_afgetrokken_mwh': round(_lp_prep['bestaand_periode_mwh'], 3),
            'nieuw_mwh': round(_lp_prep['nieuw_periode_mwh'], 3),
            'totaal_laadvermogen_kw': round(_lp_prep['tot_cap_kw'], 1),
            'ondergrens_batterij_kw': round(_lp_prep['tot_cap_kw'], 1),
            'piek_ev_kw': round(max(_ev_load) if _ev_load else 0.0, 1),
            # v1.8.10: automatische aansluitingsverhoging omdat de (manuele) batterij
            # ontoereikend was (0 = geen verhoging toegepast).
            'toegangsvermogen_verhoogd_kw': _conn_verhoogd_kw,
            'dc_bus_mwh': round(sum(_dc_bus_kw) * 0.25 / 1000.0, 3) if _dc_bus_kw else 0.0,   # v1.34.0: DC-lader op de batterij
            # v1.8: capaciteits-check + dimensionering (opstelling 1 = verhoging, opstelling 2 = batterij).
            'capaciteit': _lp_cap,
            # v1.9: PER LAADPLEIN — kerncijfers + de kwartier-array van wat er effectief
            # geladen werd. Voedt het laadplein-hoofdstuk in het financieel rapport
            # (overzicht + heatmap per plein). Afgerond op 0,1 kW om de payload klein te
            # houden: ~35.040 waarden per plein.
            'pleinen': [
                {
                    'naam': _p['naam'],
                    'aantal': _p['aantal'],
                    'bestaand': _p['bestaand'],
                    'modus': _p.get('modus'),
                    'cap_kw': round(_p['cap_kw'], 1),
                    'dag_kwh': round(_p['dag_kwh'], 1),
                    'gevraagd_mwh': round(_p['periode_kwh'] / 1000.0, 3),
                    'geladen_mwh': round(sum(_p['load_kw']) * 0.25 / 1000.0, 3),
                    'tekort_mwh': round(_p['tekort_kwh'] / 1000.0, 3),
                    'piek_kw': round(max(_p['load_kw']) if _p['load_kw'] else 0.0, 1),
                    'load_kw': [round(_x, 1) for _x in _p['load_kw']],
                }
                for _p in _ev_per_plein
            ],
        },
        'maandstaten': maandstaten,
        'soc_reeks': soc_all[:N],  # cap to N
        # v1.8.11: per-kwartier-arrays voor het financieel rapport (heatmaps).
        # Compact afgerond. vermogen>0 = afname, <0 = injectie. kost = all-in €/MWh
        # (afname: spot+markup+belastingen ; injectie: −(spot−markdown), = inkomst).
        'profielen': (lambda _mk=(inp['contract'].get('markup_eur_mwh',0) or 0),
                             _md=(inp['contract'].get('markdown_eur_mwh',0) or 0),
                             _eb=bool(inp.get('emit_batt_profielen')),
                             _bel=((inp['contract'].get('gsc_eur_mwh',0) or 0)
                                   +(inp['contract'].get('wkk_eur_mwh',0) or 0)
                                   +(inp['contract'].get('vergroening_eur_per_mwh',0) or 0)): {
            'n': N,
            'van': sim_timestamps[0].isoformat() if N else None,
            'vermogen_aansluiting_kw': [round(grid_in_all[i] - grid_out_all[i], 1) for i in range(N)],
            'spot_prijs_eur_mwh': [round(spot_actual[i], 1) for i in range(N)],
            'kost_eur_mwh': [
                round((spot_actual[i] + _mk + _bel) if (grid_in_all[i] - grid_out_all[i]) >= 0
                      else -(spot_actual[i] - _md), 1)
                for i in range(N)
            ],
            # v1.9.3 (26-09): batterij-profielen ENKEL op verzoek (emit_batt_profielen, gezet door
            #   /api/energiekompas/bedrijf-rapport). Standaard weggelaten: ze verdubbelden anders de
            #   'profielen'-payload (~700 KB → ~1,4 MB) op ELKE sim. /api/opstelling geeft de VOLLE sim-resultaten
            #   van 3 varianten terug → bij de opstelling-sweep (veel calls, extra groot zonder batterij) liep de
            #   client vast met "Load failed". De consument (bedrijf-rapport) valt terug op [] als ze ontbreken.
            **({
                'soc_kwh':          ([round(soc_all[i], 1)   for i in range(N)] if len(soc_all)   >= N else []),
                'batt_ontladen_kw': ([round(p_dis_all[i], 1) for i in range(N)] if len(p_dis_all) >= N else []),
                'batt_laden_kw':    ([round(p_ch_all[i], 1)  for i in range(N)] if len(p_ch_all)  >= N else []),
            } if _eb else {}),
            # v1.24.0 (Johan 30-10): MARKT-EDU — extra per-kwartier-reeksen ENKEL op verzoek (emit_edu): onbalansprijs, benutte PV,
            #   afgezette PV (vóór − na afzetten) en verbruik. Voor de educatieve pagina «Uw profiel op de markt».
            **({
                'imb_prijs_eur_mwh': [round(imb_actual[i], 1) for i in range(N)] if len(imb_actual) >= N else [],
                'pv_kw':             [round(pv_kw[i], 1) for i in range(N)] if len(pv_kw) >= N else [],
                'pv_afgezet_kw':     [round(max(0.0, pv_kw_origineel[i] - pv_kw[i]), 1) for i in range(N)] if (len(pv_kw_origineel) >= N and len(pv_kw) >= N) else [],
                'verbruik_kw':       [round(consumption_kw[i], 1) for i in range(N)] if len(consumption_kw) >= N else [],
            } if inp.get('emit_edu') else {}),
            # v1.33.0 (Johan 16-12): STROMEN — benutte PV, volle last en gebouwlast per kwartier (laadpalen = verbruik − gebouw), ENKEL op
            #   verzoek (emit_stromen, gezet door het klantrapport / het Energie-Bezoek) → server bouwt het kruis/de ster en de donuts.
            **({
                'pv_kw':       [round(pv_kw[i], 1) for i in range(N)] if len(pv_kw) >= N else [],
                'verbruik_kw': [round(consumption_kw[i], 1) for i in range(N)] if len(consumption_kw) >= N else [],
                'gebouw_kw':   [round(_load_gebouw_kw[i], 1) for i in range(N)] if (_load_gebouw_kw is not None and len(_load_gebouw_kw) >= N) else [],
            } if inp.get('emit_stromen') else {}),
        })(),
        'piekoverschrijdingen': {
            'aantal_zacht': aantal_overschr_zacht,
            'aantal_hard': aantal_overschr_hard,
            'kwartieren_zacht': [
                sim_timestamps[i].isoformat() for i in range(N) if over_afn_zacht_all[i] > 0.01
            ][:100],
            'kwartieren_hard': [
                sim_timestamps[i].isoformat() for i in range(N) if over_afn_hard_all[i] > 0.01
            ][:100],
        },
        # v1.6 wijziging G+L: LP-diagnostics top-level. Geeft UI een groen/geel/rood
        # badge zodat advisors weten of LP-oplos-rate gezond is voor deze scenario.
        # v1.7: maand-niveau velden toegevoegd (BSP-modus draait nu per maand);
        # bestaande dag-niveau velden blijven gevuld als aggregaat (dagen in maanden)
        # voor backwards-compat met Simulator.txt v1.18 badge-logica.
        'lp_diagnostics': {
            'totaal_dagen': n_dagen,
            'optimal_dagen': lp_optimal_count,
            'retry1_dagen': lp_retry1_count,
            'retry2_dagen': lp_retry2_count,
            'verloren_dagen': lp_verloren_dagen,
            # v1.7 maand-niveau (alleen gevuld in BSP-modus; anders 0/[])
            'totaal_maanden': (
                lp_optimal_maanden + lp_retry1_maanden + lp_retry2_maanden
                + len(lp_feasibility_maanden) + len(lp_verloren_maanden)
            ),
            'optimal_maanden': lp_optimal_maanden,
            'retry1_maanden': lp_retry1_maanden,
            'retry2_maanden': lp_retry2_maanden,
            # v1.8: maanden opgelost via haalbaar-dispatch (fysieke aansluiting
            # bewust overschreden om last te bedienen — prioriteit haalbaarheid)
            'feasibility_maanden': lp_feasibility_maanden,
            'verloren_maanden': lp_verloren_maanden,
        },
        'data_periode': {
            'van': sim_timestamps[0].isoformat(),
            'tot': sim_timestamps[-1].isoformat(),
            'aantal_kwartieren': N,
            # v1.5 sessie 4: diagnose voor base-case-flow + KPI-tegel
            'type': periode_type,
            'is_specifiek': is_specifiek,
            'n_kalendermaanden': n_maanden_voor_factuur,
            'effectief_jaarverbruik_mwh': effectief_jaarverbruik_mwh,
            'periode_volume_mwh': inp['jaarverbruik_mwh'] if is_specifiek else None,
        },
    }
    output['maximumtarief_lp_maanden'] = _mt_lp_maanden   # v1.26.0
    if _tv_pmin_out is not None:
        output['_tv_pmin'] = _tv_pmin_out                  # v1.26.0

    log.info("=== Simulator klaar ===")
    return output


# v1.26.0 (Johan 03-11): TOEGANGSVERMOGEN ALS KEUZE PER OPSTELLING (opt-in inp['tv_optimaliseer'], enkel met batterij, MS-tarief met
#   toegangsvermogen > 0, zonder laadplein en met sturing). Volgorde van Johan:
#   (1) laagste toegangsvermogen waarbij al het verbruik geleverd wordt — zelfconsumptie eerst, batterij voor de pieken (_tv_pmin_kw),
#       met een veiligheidsmarge = (1 − piek_realisatie) × (natuurlijke piek − minimum) (EMS met voorspellingen, zelfde 75 %-regel);
#   (2) arbitrage binnen dat contract;
#   (3) het contract terug laten stijgen (midden, oorspronkelijk) zolang de extra arbitrage meer oplevert dan het toegangsvermogen kost.
#   De goedkoopste jaarfactuur (excl. btw) wint. Output: toegangsvermogen_opt {contract_kw, gekozen_kw, voorstel_kw, p_min_kw,
#   p_nat_kw, kandidaten[{kw, subtotaal}], besparing_eur}. Zonder vlag of buiten de voorwaarden: identiek aan v1.25.0.
TV_MIN_BESPARING = 250.0   # €/jaar: kleiner voordeel → contract behouden


def _tv_toepasbaar(inp: dict) -> bool:
    try:
        b = inp.get('batterij') or {}
        t = ((inp.get('netbeheer') or {}).get('tarieven') or {})
        return (bool(inp.get('tv_optimaliseer')) and float(b.get('kw', 0) or 0) > 0 and float(b.get('kwh', 0) or 0) > 0
                and float(t.get('toegangsvermogen_eur_kw_jaar', 0) or 0) > 0
                and not (inp.get('laadpleinen') or []) and not inp.get('geen_arbitrage') and not inp.get('zelfconsumptie_dom')
                and _contract_kw_van(inp.get('aansluiting')) > 0)
    except Exception:
        return False


def _met_contract(inp: dict, kw: float) -> dict:
    import copy as _copy
    a = _copy.deepcopy(inp)
    a['tv_optimaliseer'] = False
    a.pop('_tv_pmin_bereken', None)
    aa = dict(a.get('aansluiting') or {})
    aa['max_afname_kw_hard'] = kw
    aa['toegangsvermogen_kw'] = kw
    try:
        if float(aa.get('max_afname_kw_zacht', 1e9) or 1e9) > kw:
            aa['max_afname_kw_zacht'] = kw
    except (TypeError, ValueError):
        aa['max_afname_kw_zacht'] = kw
    a['aansluiting'] = aa
    return a


def run_simulation(inp: dict) -> dict:
    if not _tv_toepasbaar(inp):
        return _run_simulation_kern(inp)
    import copy as _copy
    import time as _time
    _t0 = _time.time()
    _budget = float(inp.get('tv_budget_s') or 110.0)   # server-time-out is 150 s: extra kandidaten enkel als ze erin passen
    contract = _contract_kw_van(inp.get('aansluiting'))
    a0 = _copy.deepcopy(inp)
    a0['tv_optimaliseer'] = False
    a0['_tv_pmin_bereken'] = True
    r0 = _run_simulation_kern(a0)
    _t_r0 = _time.time() - _t0
    info = r0.get('_tv_pmin') or {}
    p_min = float(info.get('p_min_kw') or 0.0)
    p_nat = float(info.get('p_nat_kw') or 0.0)
    f = inp.get('piek_realisatie')
    f = 0.75 if f is None else max(0.0, min(1.0, float(f)))
    sub = lambda r: float(((r or {}).get('jaarfactuur') or {}).get('subtotaal_excl_btw') or 0.0)
    kand = [{'kw': contract, 'subtotaal': round(sub(r0), 2)}]
    out = {'contract_kw': contract, 'gekozen_kw': contract, 'p_min_kw': round(p_min, 1), 'p_nat_kw': round(p_nat, 1),
           'voorstel_kw': None, 'kandidaten': kand, 'besparing_eur': 0.0, 'piek_realisatie': f}
    beste, beste_kw = r0, contract
    if p_min > 0 and p_nat > 0:
        p_c = float(math.ceil((p_min + (1.0 - f) * max(0.0, p_nat - p_min)) / 5.0) * 5)
        p_c = min(p_c, contract)
        out['voorstel_kw'] = p_c
        if p_c < 0.95 * contract:
            def _energie(r):
                try:
                    return float((((r or {}).get('jaarfactuur') or {}).get('groepen') or {}).get('A_energiekost', {}).get('_subtotaal') or 0.0)
                except Exception:
                    return 0.0
            def _probeer(kw):
                _dur = max(1.0, _t_r0)
                if (_time.time() - _t0) + 1.15 * _dur > _budget:
                    log.warning(f"tv-kandidaat {kw} kW overgeslagen (tijdsbudget {_budget:.0f} s)")
                    out['budget_overschreden'] = True
                    return None
                try:
                    rk = _run_simulation_kern(_met_contract(inp, kw))
                except Exception as e:
                    log.warning(f"tv-kandidaat {kw} kW faalde: {e}")
                    return None
                kand.append({'kw': kw, 'subtotaal': round(sub(rk), 2)})
                return rk
            res = {}
            rc = _probeer(p_c)
            if rc is not None:
                res[p_c] = rc
                # (3) terug verhogen enkel als het lagere contract arbitrage kostte (energiekost hoger dan bij het oude contract)
                p_mid = float(math.ceil(((p_c + contract) / 2.0) / 5.0) * 5)
                if _energie(rc) > _energie(r0) + 1.0 and p_c + 5 <= p_mid <= contract - 5:
                    rm = _probeer(p_mid)
                    if rm is not None:
                        res[p_mid] = rm
            # een lager contract enkel als het minstens TV_MIN_BESPARING oplevert (anders geen overschrijdingsrisico voor niets)
            for kw, rk in sorted(res.items()):
                if sub(rk) < sub(beste) - (TV_MIN_BESPARING if beste is r0 else 0.5):
                    beste, beste_kw = rk, kw
    out['gekozen_kw'] = beste_kw
    out['besparing_eur'] = round(sub(r0) - sub(beste), 2)
    out['kandidaten'] = sorted(kand, key=lambda x: x['kw'])
    beste['toegangsvermogen_opt'] = out
    beste.pop('_tv_pmin', None)
    log.info(f"tv-optimalisatie: contract {contract} kW → gekozen {beste_kw} kW (p_min {p_min:.0f}, voorstel {out['voorstel_kw']}) "
             f"· besparing € {out['besparing_eur']:.0f}/jaar")
    return beste


# =============================================================================
# BATTERIJ-ARBITRAGE ANALYSE (v1.5 — M1/M2/M3)
# Heuristic, geen LP. Snel (<1s). Sales-tool.
# =============================================================================

def _build_full_profiles(inp: dict, sim_timestamps: list) -> tuple:
    """
    Bouw consumption_kw en pv_kw arrays voor de sim-periode.
    Hergebruikt build_consumption_profile en build_pv_profile.
    Returns: (consumption_kw[N], pv_kw[N])
    """
    N = len(sim_timestamps)

    # Verbruiksprofiel
    basis_profiel = inp.get('profiel_kwartier') or inp.get('profiel_voorbeeld_eerste_24u')
    if basis_profiel and len(basis_profiel) < 35040:
        # Uitgebreide voorbeeld-input: herhaal dagprofiel tot 35040 kwartieren
        dag_len = 96
        if len(basis_profiel) <= dag_len:
            herhaal = (35040 // dag_len) + 1
            basis_profiel = (basis_profiel * herhaal)[:35040]
        # Renormaliseer
        s = sum(basis_profiel)
        if s > 0:
            basis_profiel = [v / s for v in basis_profiel]

    aanvullingen = inp.get('aanvullingen') or {}
    consumption_kw = build_consumption_profile(
        basis_profiel, inp['jaarverbruik_mwh'], aanvullingen, sim_timestamps
    )

    # PV-profiel
    pv_conf = inp.get('pv') or {}
    kwp = float(pv_conf.get('kwp', 0))
    spec_rend = float(pv_conf.get('specifiek_rendement_kwh_per_kwp', 950))
    pv_vorm = pv_conf.get('vorm_kwartier') or pv_conf.get('vorm_voorbeeld_juni_dag') or []
    pv_kw = build_pv_profile(pv_vorm, kwp, spec_rend, sim_timestamps)

    return consumption_kw, pv_kw


def _get_markt_arrays(inp: dict, N: int) -> tuple:
    """
    Haal DAM en IMB arrays op uit inp['markt'] of genereer dummy-data.
    Returns: (dam_eur_mwh[N], imb_eur_mwh[N])
    Beide arrays hebben lengte N.
    """
    markt = inp.get('markt') or {}
    dam_raw = markt.get('spot_kwartier') or []
    imb_raw = markt.get('imb_kwartier') or []

    # Lengte aanpassen/herhalen indien nodig
    def _fit(arr, n):
        if not arr:
            return None
        if len(arr) >= n:
            return list(arr[:n])
        # Herhaal circulair
        out = []
        while len(out) < n:
            out.extend(arr)
        return out[:n]

    dam = _fit(dam_raw, N)
    imb = _fit(imb_raw, N)

    # Fallback: Belgisch seizoens-gemiddelde als geen data
    if dam is None:
        import math as _math
        dam = []
        for i in range(N):
            uur = (i % 96) / 4.0
            dag_type = (i // 96) % 7
            seizoen = _math.sin(2 * _math.pi * i / (96 * 365)) * 25
            dag_cyclus = 40 + 30 * _math.sin(_math.pi * (uur - 6) / 12) * (1 if 6 <= uur <= 22 else 0.3)
            weekend = -10 if dag_type >= 5 else 0
            dam.append(max(-50, dag_cyclus + seizoen + weekend))
    if imb is None:
        imb = [dam[i] + (5 if i % 3 == 0 else -8) for i in range(N)]

    return dam, imb


def _maand_van_index(idx: int, sim_timestamps: list) -> int:
    """Geeft maand (1-12) voor kwartier-index idx."""
    return sim_timestamps[idx].month if idx < len(sim_timestamps) else 1


def _dag_van_index(idx: int) -> int:
    """Geeft dag-nummer (0-based) voor kwartier-index."""
    return idx // 96


# ---- Categorie 1: Maandpiek-shaving ----------------------------------------

def _categorie1_piekshaving(
    consumption_kw: list,
    pv_kw: list,
    sim_timestamps: list,
    batt: dict,
    aansluiting: dict,
    netbeheer: dict,
    cycli_per_jaar: int,
) -> float:
    """
    Berekent jaarlijkse besparing via maandpiek-shaving.
    Returns: besparing_eur_jaar (float), lijst van maandpieken (kw)
    """
    N = len(consumption_kw)
    kw_batt = float(batt['kw'])
    kwh_batt = float(batt['kwh'])
    dod = float(batt.get('dod_pct', 95)) / 100.0 if batt.get('dod_pct', 95) > 1.5 else float(batt.get('dod_pct', 0.95))
    kwh_eff = kwh_batt * dod

    tarieven = netbeheer.get('tarieven', {})
    maandpiek_tarief_per_kw_jaar = float(tarieven.get('maandpiek_eur_kw_jaar', 59.76))
    maandpiek_tarief_per_kw_maand = maandpiek_tarief_per_kw_jaar / 12.0

    # Netto afname per kwartier (positief = afname van net)
    netto_afname = [max(0.0, consumption_kw[i] - pv_kw[i]) for i in range(N)]

    # Cyclus-budget per maand in kWh dispatch
    kwh_dispatch_per_dag = cycli_per_jaar * kwh_eff / 365.0
    kwh_budget_per_maand = kwh_dispatch_per_dag * 30.5

    besparing_totaal = 0.0
    maandpieken = {}

    # Groepeer per maand
    maanden = {}
    for i, ts in enumerate(sim_timestamps):
        m = ts.month
        if m not in maanden:
            maanden[m] = []
        maanden[m].append(i)

    for m, indices in sorted(maanden.items()):
        afnames_m = [(netto_afname[i], i) for i in indices]
        if not afnames_m:
            continue
        max_piek = max(v for v, _ in afnames_m)
        maandpieken[m] = max_piek

        # Top-10 pieken sorteren (hoogste eerst)
        afnames_gesorteerd = sorted(afnames_m, key=lambda x: -x[0])
        top10 = afnames_gesorteerd[:10]

        # Bepaal drempel: batterij kan pieken aftoppen
        # Hoeveel kWh nodig om alle top-10 pieken terug te brengen tot drempel?
        # Drempel iteratief zoeken: begin bij piek, verlaag totdat budget op is
        drempel = max_piek
        kwh_ingezet = 0.0
        beschikbaar = min(kwh_budget_per_maand * 0.5, kwh_eff)  # 50% voor shaving (rest voor laden)

        for target_drempel in sorted(set(v for v, _ in top10)):
            extra_kwh = sum(
                max(0, v - target_drempel) * 0.25
                for v, _ in top10
            )
            if extra_kwh <= beschikbaar:
                drempel = target_drempel
                kwh_ingezet = extra_kwh
            else:
                break

        # Hoeveel kW gereduceerd?
        piek_reductie = max(0.0, max_piek - drempel)
        piek_reductie = min(piek_reductie, kw_batt)  # max batterij-vermogen

        besparing_m = piek_reductie * maandpiek_tarief_per_kw_maand
        besparing_totaal += besparing_m

    return besparing_totaal, maandpieken


# ---- Categorie 2: DAM intra-day arbitrage -----------------------------------

def _categorie2_dam_arbitrage(
    dam_eur_mwh: list,
    sim_timestamps: list,
    batt: dict,
    cycli_per_jaar: int,
) -> float:
    """
    Heuristic DAM-arbitrage: per dag, laad bij laagste N kwartieren, ontlaad bij hoogste.
    Chronologie gerespecteerd: laad-kwartieren moeten VOOR ontlaad-kwartieren vallen.
    Returns: revenue_eur_jaar
    """
    N = len(dam_eur_mwh)
    n_dagen = N // 96
    kw_batt = float(batt['kw'])
    kwh_batt = float(batt['kwh'])
    dod = float(batt.get('dod_pct', 95)) / 100.0 if batt.get('dod_pct', 95) > 1.5 else float(batt.get('dod_pct', 0.95))
    rte = float(batt.get('rte_pct', 92)) / 100.0 if batt.get('rte_pct', 92) > 1.5 else float(batt.get('rte_pct', 0.92))
    kwh_eff = kwh_batt * dod

    cycli_per_dag = cycli_per_jaar / 365.0
    kwh_per_cyclus = kwh_eff  # één volledige cyclus
    kwh_laad_per_dag = cycli_per_dag * kwh_per_cyclus  # budget laden
    # Max kWh per kwartier via laad/ontlaad-vermogen
    kwh_per_kwartier_max = kw_batt * 0.25

    revenue_totaal = 0.0

    for d in range(n_dagen):
        i0 = d * 96
        i1 = min(i0 + 96, N)
        dag_spot = dam_eur_mwh[i0:i1]
        n_qt = len(dag_spot)
        if n_qt < 4:
            continue

        # Aantal kwartieren voor laden/ontladen
        n_laad_qt = max(1, int(kwh_laad_per_dag / kwh_per_kwartier_max))
        n_laad_qt = min(n_laad_qt, n_qt // 2)

        # Sorteer kwartier-indices op prijs
        gesorteerd_asc = sorted(range(n_qt), key=lambda x: dag_spot[x])
        gesorteerd_desc = sorted(range(n_qt), key=lambda x: -dag_spot[x])

        laad_indices = set(gesorteerd_asc[:n_laad_qt])
        ontlaad_indices = set(gesorteerd_desc[:n_laad_qt])

        # Chronologie: verwijder ontlaad-momenten die VOOR laad-momenten vallen
        # (gebruik mediaan laad-tijdstip als splitsgrens)
        if laad_indices and ontlaad_indices:
            laad_mediaan = sorted(laad_indices)[len(laad_indices) // 2]
            ontlaad_indices = {t for t in ontlaad_indices if t > laad_mediaan}

        if not laad_indices or not ontlaad_indices:
            continue

        laad_prijs = sum(dag_spot[t] for t in laad_indices) / len(laad_indices)
        ontlaad_prijs = sum(dag_spot[t] for t in ontlaad_indices) / len(ontlaad_indices)
        spread = ontlaad_prijs - laad_prijs

        if spread <= 0:
            continue

        # kWh geladen = cycli_per_dag × kwh_per_cyclus (begrensd door budget)
        kwh_geladen = min(kwh_laad_per_dag, n_laad_qt * kwh_per_kwartier_max)
        kwh_ontladen = kwh_geladen * rte

        # Revenue: ontladen × (ontlaadprijs - inkoopkost / rte)
        # Netto: kwh_ontladen × spread / 1000 - kwh_geladen × inkoopkost / 1000
        # Vereenvoudigd: kwh_ontladen × spread_netto / 1000
        revenue_dag = kwh_ontladen * spread / 1000.0

        # Schaal naar dag
        dagen_in_sim = n_dagen
        revenue_totaal += revenue_dag

    # Schaal naar volledig jaar (sim kan korter zijn)
    if n_dagen > 0 and n_dagen < 365:
        revenue_totaal *= 365.0 / n_dagen

    return revenue_totaal


# ---- Categorie 3: PV-curtail-vermijding ------------------------------------

def _categorie3_pv_curtail(
    consumption_kw: list,
    pv_kw: list,
    dam_eur_mwh: list,
    batt: dict,
    cycli_per_jaar: int,
) -> float:
    """
    Kwartieren met DAM<0 én PV>verbruik: batterij absorbeert overschot ipv injectie.
    Returns: revenue_eur_jaar
    """
    N = len(consumption_kw)
    kw_batt = float(batt['kw'])
    kwh_batt = float(batt['kwh'])
    dod = float(batt.get('dod_pct', 95)) / 100.0 if batt.get('dod_pct', 95) > 1.5 else float(batt.get('dod_pct', 0.95))
    kwh_eff = kwh_batt * dod

    kwh_dispatch_per_dag = cycli_per_jaar * kwh_eff / 365.0

    # Alle kandidaten: DAM<0 en PV>verbruik
    kandidaten = []
    for i in range(N):
        if dam_eur_mwh[i] < 0 and pv_kw[i] > consumption_kw[i]:
            overschot_kw = pv_kw[i] - consumption_kw[i]
            kan_laden_kw = min(overschot_kw, kw_batt)
            kan_laden_kwh = kan_laden_kw * 0.25
            waarde_eur = kan_laden_kwh * abs(dam_eur_mwh[i]) / 1000.0
            dag = i // 96
            kandidaten.append((i, dag, kan_laden_kwh, waarde_eur))

    # Sorteer op hoogste marginale waarde (EUR per kWh)
    kandidaten.sort(key=lambda x: -(x[3] / x[2] if x[2] > 0 else 0))

    # Alloceer met dagbudget
    budget_per_dag = {}
    revenue_totaal = 0.0

    for idx, dag, kwh_nodig, eur_winst in kandidaten:
        budget_dag = budget_per_dag.get(dag, kwh_dispatch_per_dag * 0.3)  # max 30% budget voor curtail
        if budget_dag >= kwh_nodig:
            revenue_totaal += eur_winst
            budget_per_dag[dag] = budget_dag - kwh_nodig
        elif budget_dag > 0:
            # Gedeeltelijke allocatie
            fractie = budget_dag / kwh_nodig
            revenue_totaal += eur_winst * fractie
            budget_per_dag[dag] = 0.0

    # Schaal naar jaar
    n_dagen = N // 96
    if n_dagen > 0 and n_dagen < 365:
        revenue_totaal *= 365.0 / n_dagen

    return revenue_totaal


# ---- Categorie 4: IMB-arbitrage --------------------------------------------

def _categorie4_imb_arbitrage(
    dam_eur_mwh: list,
    imb_eur_mwh: list,
    batt: dict,
    cycli_per_jaar: int,
    capture_rate: float = 0.018,
) -> float:
    """
    BSP IMB-spread capture: capture_rate × |IMB-DAM| × flex_kWh.
    Returns: revenue_eur_jaar
    """
    N = len(dam_eur_mwh)
    kw_batt = float(batt['kw'])
    kwh_batt = float(batt['kwh'])
    dod = float(batt.get('dod_pct', 95)) / 100.0 if batt.get('dod_pct', 95) > 1.5 else float(batt.get('dod_pct', 0.95))
    kwh_eff = kwh_batt * dod

    kwh_dispatch_per_dag = cycli_per_jaar * kwh_eff / 365.0
    flex_kwh_per_kwartier = kw_batt * 0.25  # max flex per kwartier

    # Alle kwartieren met spread > drempel
    DREMPEL_EUR_MWH = 15.0
    kandidaten = []
    for i in range(N):
        spread = abs(imb_eur_mwh[i] - dam_eur_mwh[i])
        if spread > DREMPEL_EUR_MWH:
            kwh = min(flex_kwh_per_kwartier, kwh_eff)
            winst = capture_rate * spread * kwh / 1000.0
            dag = i // 96
            kandidaten.append((i, dag, kwh, winst))

    # Sorteer op marginale waarde
    kandidaten.sort(key=lambda x: -(x[3] / x[2] if x[2] > 0 else 0))

    budget_per_dag = {}
    revenue_totaal = 0.0

    for idx, dag, kwh_nodig, eur_winst in kandidaten:
        budget_dag = budget_per_dag.get(dag, kwh_dispatch_per_dag * 0.4)
        if budget_dag >= kwh_nodig:
            revenue_totaal += eur_winst
            budget_per_dag[dag] = budget_dag - kwh_nodig
        elif budget_dag > 0:
            fractie = budget_dag / kwh_nodig
            revenue_totaal += eur_winst * fractie
            budget_per_dag[dag] = 0.0

    # Schaal naar jaar
    n_dagen = N // 96
    if n_dagen > 0 and n_dagen < 365:
        revenue_totaal *= 365.0 / n_dagen

    return revenue_totaal


# ---- Gecombineerde allocatie met marginale waarde --------------------------

def _alloceer_met_marginale_waarde(
    consumption_kw: list,
    pv_kw: list,
    dam_eur_mwh: list,
    imb_eur_mwh: list,
    sim_timestamps: list,
    batt: dict,
    aansluiting: dict,
    netbeheer: dict,
    cycli_per_jaar: int,
    capture_rate: float = 0.018,
) -> dict:
    """
    Gecorrigeerde allocatie v1.5b:
    - Cat2+Cat4 GECOMBINEERD per dag: gebruik min(DAM,IMB) voor laden,
      max(DAM,IMB) voor ontladen. Dit repliceert de LP-dispatch die zowel
      DAM-arbitrage als IMB-afrekening tegelijk maximaliseert.
    - Cat1: maandpiek-shaving op apart budget (30% van dagtotaal).
    - Cat3: PV-curtail-vermijding op eigen budget (negatieve DAM kwartieren).
    - Cyclus-budget: Cat2+Cat4 deelt 70%, Cat1 krijgt 30%.
    Returns: { piekshaving_eur, dam_arb_eur, pv_curtail_eur, imb_arb_eur, maandpieken_kw }
    """
    N = len(consumption_kw)
    n_dagen = max(1, N // 96)
    kw_batt = float(batt['kw'])
    kwh_batt = float(batt['kwh'])
    dod = float(batt.get('dod_pct', 95)) / 100.0 if batt.get('dod_pct', 95) > 1.5 else float(batt.get('dod_pct', 0.95))
    rte = float(batt.get('rte_pct', 92)) / 100.0 if batt.get('rte_pct', 92) > 1.5 else float(batt.get('rte_pct', 0.92))
    kwh_eff = kwh_batt * dod
    kwh_per_qt = kw_batt * 0.25

    kwh_budget_per_dag = cycli_per_jaar * kwh_eff / 365.0
    # Budget-splits: 90% voor arbitrage (Cat2+Cat4), 10% reserve voor piekshaving (Cat1)
    # Gekalibreerd op referentie-simulator: 0.90 geeft ±1% afwijking bij BESS100/714c
    budget_arb_per_dag = kwh_budget_per_dag * 0.90
    budget_piek_per_dag = kwh_budget_per_dag * 0.10

    tarieven = netbeheer.get('tarieven', {})
    maandpiek_tarief_per_kw_jaar = float(tarieven.get('maandpiek_eur_kw_jaar', 59.76))
    maandpiek_tarief_per_kw_maand = maandpiek_tarief_per_kw_jaar / 12.0

    netto_afname = [max(0.0, consumption_kw[i] - pv_kw[i]) for i in range(N)]

    # -----------------------------------------------------------------------
    # Cat 2+4: gecombineerde DAM+IMB arbitrage per dag
    # Laden op min(DAM, IMB), ontladen op max(DAM, IMB) — chronologie bewaard
    # -----------------------------------------------------------------------
    arb_winst = 0.0
    arb_winst_dam = 0.0   # deel toewijsbaar aan DAM-arbitrage (laden/ontladen op DAM)
    arb_winst_imb = 0.0   # deel toewijsbaar aan IMB-premium boven DAM

    for d in range(n_dagen):
        i0 = d * 96
        i1 = min(i0 + 96, N)
        dag_dam = dam_eur_mwh[i0:i1]
        dag_imb = imb_eur_mwh[i0:i1]
        n_qt = len(dag_dam)
        if n_qt < 8:
            continue

        prijs_laden = [min(dag_dam[t], dag_imb[t]) for t in range(n_qt)]
        prijs_ontlaad = [max(dag_dam[t], dag_imb[t]) for t in range(n_qt)]

        # Budget: helft laden, helft ontladen
        kwh_laden_dag = budget_arb_per_dag / 2.0
        kwh_ontlaad_dag = budget_arb_per_dag / 2.0 * rte

        # Sortering: laden op goedkoopste kwartieren, ontladen op duurste
        laden_gs = sorted(range(n_qt), key=lambda t: prijs_laden[t])
        ontlaad_gs = sorted(range(n_qt), key=lambda t: -prijs_ontlaad[t])

        # Chronologie: ontlaad-kwartieren mogen niet tegelijk met laad-kwartieren zijn.
        # Exclusie-filter (geen mediaan-split): geeft ±1% vs referentie (gekalibreerd).
        n_laad_qt = max(1, int(kwh_laden_dag / kwh_per_qt) + 2)
        laden_qt = laden_gs[:min(n_laad_qt, n_qt // 2)]
        laden_set = set(laden_qt)
        ontlaad_qt = [t for t in ontlaad_gs if t not in laden_set]

        if not laden_qt or not ontlaad_qt:
            continue

        b_l, b_o = kwh_laden_dag, kwh_ontlaad_dag
        kosten_laden = 0.0
        kosten_laden_dam = 0.0
        for t in laden_qt:
            q = min(kwh_per_qt, b_l)
            if q < 0.001:
                break
            kosten_laden += prijs_laden[t] * q / 1000.0
            kosten_laden_dam += dag_dam[t] * q / 1000.0
            b_l -= q

        opbrengst_ontlaad = 0.0
        opbrengst_ontlaad_dam = 0.0
        for t in ontlaad_qt:
            q = min(kwh_per_qt, b_o)
            if q < 0.001:
                break
            opbrengst_ontlaad += prijs_ontlaad[t] * q / 1000.0
            opbrengst_ontlaad_dam += dag_dam[t] * q / 1000.0
            b_o -= q

        dag_winst = opbrengst_ontlaad - kosten_laden
        dag_winst_dam = opbrengst_ontlaad_dam - kosten_laden_dam
        arb_winst += dag_winst
        arb_winst_dam += dag_winst_dam
        arb_winst_imb += dag_winst - dag_winst_dam

    # -----------------------------------------------------------------------
    # Cat 3: PV-curtail-vermijding (kwartieren met DAM<0 en PV-overschot)
    # Eigen budget: 20% van dagtotaal
    # -----------------------------------------------------------------------
    budget_curtail_per_dag = kwh_budget_per_dag * 0.20
    curtail_budget_resterend = [budget_curtail_per_dag] * n_dagen
    curtail_winst = 0.0

    kandidaten_curtail = []
    for i in range(N):
        if dam_eur_mwh[i] < 0 and pv_kw[i] > consumption_kw[i]:
            overschot_kw = pv_kw[i] - consumption_kw[i]
            kan_laden_kwh = min(overschot_kw, kw_batt) * 0.25
            if kan_laden_kwh < 0.001:
                continue
            waarde = kan_laden_kwh * abs(dam_eur_mwh[i]) / 1000.0
            dag = i // 96
            kandidaten_curtail.append((dag, kan_laden_kwh, waarde))

    kandidaten_curtail.sort(key=lambda x: -(x[2] / x[1] if x[1] > 0 else 0))
    for dag, kwh_nodig, eur_winst in kandidaten_curtail:
        if dag >= n_dagen:
            continue
        b = curtail_budget_resterend[dag]
        if b >= kwh_nodig:
            curtail_winst += eur_winst
            curtail_budget_resterend[dag] -= kwh_nodig
        elif b > 0.001:
            curtail_winst += eur_winst * (b / kwh_nodig)
            curtail_budget_resterend[dag] = 0.0

    # -----------------------------------------------------------------------
    # Cat 1: Maandpiek-shaving
    # Budget: 30% van dag × 30 dagen per maand, alleen ontladen
    # -----------------------------------------------------------------------
    maanden_indices = {}
    for i, ts in enumerate(sim_timestamps):
        m = ts.month
        if m not in maanden_indices:
            maanden_indices[m] = []
        maanden_indices[m].append(i)

    maandpieken_kw = {}
    piekshaving_winst = 0.0

    for m, indices in sorted(maanden_indices.items()):
        if not indices:
            continue
        top10 = sorted(indices, key=lambda i: -netto_afname[i])[:10]
        if not top10:
            continue
        max_piek = netto_afname[top10[0]]
        maandpieken_kw[m] = max_piek
        if max_piek < 1.0:
            continue

        kwh_budget_maand_piek = budget_piek_per_dag * (len(indices) / 96.0)
        max_reductie = min(kw_batt, max_piek)
        drempel_target = max_piek - max_reductie
        kwh_nodig = sum(
            min(max_reductie, max(0.0, netto_afname[idx] - drempel_target)) * 0.25
            for idx in top10
        )
        if kwh_nodig < 0.001:
            continue

        fractie = min(1.0, kwh_budget_maand_piek / kwh_nodig)
        piek_reductie_kw = max_reductie * fractie
        piekshaving_winst += piek_reductie_kw * maandpiek_tarief_per_kw_maand

    # -----------------------------------------------------------------------
    # Schaal naar jaar als sim korter is
    # -----------------------------------------------------------------------
    scale = 365.0 / n_dagen if n_dagen < 365 else 1.0
    arb_winst *= scale
    arb_winst_dam *= scale
    arb_winst_imb *= scale
    curtail_winst *= scale
    piekshaving_winst *= scale

    return {
        'piekshaving_eur': piekshaving_winst,
        'dam_arb_eur': arb_winst_dam,
        'pv_curtail_eur': curtail_winst,
        'imb_arb_eur': arb_winst_imb,
        'maandpieken_kw': maandpieken_kw,
    }



# ---- Hoofdfunctie: analyseer_pieken_en_arbitrage ---------------------------

def analyseer_pieken_en_arbitrage(inp: dict) -> dict:
    """
    Batterij-arbitrage analyse als sales-tool.
    
    Verwacht: zelfde input als run_simulation + optioneel _analyse_config:
      {
        "cycli_per_jaar_default": 540,
        "horizon_jaren": 15,
        "vervanging_toggle": false,
        "capture_rate": 0.018
      }
    
    Returns: JSON conform design-doc batterij-analyse-design.md
      {
        "max_piek_huidig_kw": float,
        "kandidaat_pieken_per_maand": [...],
        "scenarios": [
          { "cycli_per_jaar": 365|540|720|900,
            "levensduur_jaren": float,
            "kwh_dispatch_per_dag": float,
            "per_jaar": [...],
            "cumulatief_horizon_eur": float
          }, ...
        ]
      }
    """
    log.info("=== Batterij-analyse start ===")

    # ---- Configuratie ----
    analyse_conf = inp.get('_analyse_config') or {}
    horizon_jaren = int(analyse_conf.get('horizon_jaren', 15))
    vervanging_toggle = bool(analyse_conf.get('vervanging_toggle', False))
    capture_rate = float(analyse_conf.get('capture_rate', 0.018))

    batt = inp.get('batterij') or {}
    aansluiting = inp.get('aansluiting') or {}
    netbeheer = inp.get('netbeheer') or {}

    kw_batt = float(batt.get('kw', 50))
    kwh_batt = float(batt.get('kwh', 100))
    dod = float(batt.get('dod_pct', 95)) / 100.0 if batt.get('dod_pct', 95) > 1.5 else float(batt.get('dod_pct', 0.95))
    max_cycli = float(batt.get('max_cycli', 8000))
    capex_eur = float(batt.get('capex_eur', 40000))
    kwh_eff = kwh_batt * dod

    # ---- Sim-timestamps ----
    van = parse_iso_date(inp['simulatieperiode']['van'])
    tot = parse_iso_date(inp['simulatieperiode']['tot'])
    sim_timestamps = []
    cur = van
    while cur < tot:
        sim_timestamps.append(cur)
        cur = cur + timedelta(minutes=15)
    N = len(sim_timestamps)
    log.info(f"Sim-periode: {van.date()} → {tot.date()}, {N} kwartieren")

    # ---- Profielen ----
    consumption_kw, pv_kw = _build_full_profiles(inp, sim_timestamps)

    # ---- Marktdata ----
    dam, imb = _get_markt_arrays(inp, N)

    # ---- Huidige max piek ----
    netto_afname = [max(0.0, consumption_kw[i] - pv_kw[i]) for i in range(N)]
    max_piek_kw = max(netto_afname) if netto_afname else 0.0

    # ---- Kandidaat pieken per maand ----
    maanden_data = {}
    for i, ts in enumerate(sim_timestamps):
        m = ts.month
        if m not in maanden_data:
            maanden_data[m] = {'max_kw': 0.0, 'max_ts': ts}
        if netto_afname[i] > maanden_data[m]['max_kw']:
            maanden_data[m]['max_kw'] = netto_afname[i]
            maanden_data[m]['max_ts'] = ts

    kandidaat_pieken = [
        {
            'maand': m,
            'max_piek_kw': round(data['max_kw'], 2),
            'datum': data['max_ts'].isoformat(),
        }
        for m, data in sorted(maanden_data.items())
    ]

    # ---- Scenarios: 365 / 540 / 720 / 900 cycli/jaar ----
    scenario_cycli = [365, 540, 720, 900]
    scenarios = []

    for cycli_per_jaar in scenario_cycli:
        levensduur_jaren = max_cycli / cycli_per_jaar
        kwh_dispatch_per_dag = cycli_per_jaar * kwh_eff / 365.0

        log.info(f"Scenario {cycli_per_jaar} cycli/jaar: levensduur {levensduur_jaren:.1f}j, dispatch {kwh_dispatch_per_dag:.1f} kWh/dag")

        # Jaar-1 revenue via marginale-waarde allocatie
        jaar1 = _alloceer_met_marginale_waarde(
            consumption_kw, pv_kw, dam, imb,
            sim_timestamps, batt, aansluiting, netbeheer,
            cycli_per_jaar, capture_rate
        )
        piekshaving_j1 = jaar1['piekshaving_eur']
        dam_arb_j1 = jaar1['dam_arb_eur']
        pv_curtail_j1 = jaar1['pv_curtail_eur']
        imb_arb_j1 = jaar1['imb_arb_eur']
        totaal_j1 = piekshaving_j1 + dam_arb_j1 + pv_curtail_j1 + imb_arb_j1

        # Per-jaar met lineaire degradatie (M2)
        per_jaar = []
        cumulatief = 0.0
        vervanging_jaar = levensduur_jaren
        vorige_vervanging = 0

        for j in range(1, horizon_jaren + 1):
            # Bepaal huidige batterij-leeftijd (na vervanging)
            leeftijd = j - vorige_vervanging
            huidige_levensduur = max_cycli / cycli_per_jaar

            if leeftijd <= huidige_levensduur:
                # Lineaire degradatie: 100% → 80% over volledige levensduur
                cap_pct = 1.0 - (leeftijd / huidige_levensduur) * 0.20
                cap_pct = max(0.80, min(1.0, cap_pct))
                actief = True
                vervanging_capex = 0.0
            elif vervanging_toggle:
                # Vervanging: nieuwe batterij
                vorige_vervanging = j - 1
                leeftijd = 1
                cap_pct = 1.0 - (leeftijd / (max_cycli / cycli_per_jaar)) * 0.20
                actief = True
                vervanging_capex = -capex_eur  # negatief = uitgave
            else:
                cap_pct = 0.0
                actief = False
                vervanging_capex = 0.0

            jaar_piekshaving = round(piekshaving_j1 * cap_pct, 2) if actief else 0.0
            jaar_dam = round(dam_arb_j1 * cap_pct, 2) if actief else 0.0
            jaar_pv_curtail = round(pv_curtail_j1 * cap_pct, 2) if actief else 0.0
            jaar_imb = round(imb_arb_j1 * cap_pct, 2) if actief else 0.0
            jaar_totaal = round(jaar_piekshaving + jaar_dam + jaar_pv_curtail + jaar_imb + vervanging_capex, 2)

            cumulatief += jaar_totaal

            per_jaar.append({
                'jaar': j,
                'piekshaving_eur': jaar_piekshaving,
                'dam_arb_eur': jaar_dam,
                'pv_curtail_eur': jaar_pv_curtail,
                'imb_arb_eur': jaar_imb,
                'totaal_eur': jaar_totaal,
                'batterij_capaciteit_pct': round(cap_pct * 100, 1),
                'actief': actief,
                'vervanging_capex_eur': vervanging_capex,
            })

        scenarios.append({
            'cycli_per_jaar': cycli_per_jaar,
            'levensduur_jaren': round(levensduur_jaren, 1),
            'kwh_dispatch_per_dag': round(kwh_dispatch_per_dag, 2),
            'per_jaar': per_jaar,
            'cumulatief_horizon_eur': round(cumulatief, 2),
            '_jaar1_detail': {
                'piekshaving_eur': round(piekshaving_j1, 2),
                'dam_arb_eur': round(dam_arb_j1, 2),
                'pv_curtail_eur': round(pv_curtail_j1, 2),
                'imb_arb_eur': round(imb_arb_j1, 2),
                'totaal_eur': round(totaal_j1, 2),
            },
        })

    log.info(f"Analyse klaar: {len(scenarios)} scenarios")

    return {
        'max_piek_huidig_kw': round(max_piek_kw, 2),
        'kandidaat_pieken_per_maand': kandidaat_pieken,
        'scenarios': scenarios,
        '_versie': 'v1.5-M1M2M3',
    }


# =============================================================================
# MAIN
# =============================================================================

# =============================================================================
# THUISLADEN (v0.1) — cafetariaplan-laadpaal: 50-anker zoektocht, ENKEL zonder onbalans.
# Geïsoleerd (mode 'thuisladen'); raakt geen bestaand dispatch-pad. Hergebruikt run_simulation
# per anker (bsp.actief=False = zonder onbalans, geen_aansluiting_verhoging=True = exacte install).
# Input: { _modus:'thuisladen', base:<geldige run_simulation-input>, thuisladen:{...} }
#   thuisladen: wagens[{km,kwhkm,wd_start,wd_eind,creg}], referentiekost, creg_eur_mwh, diesel_100km,
#               pv_kost, paneel_wp, laadvermogen_basis, max_kva, batt_dod, batt_rte,
#               batt_series[{kva,kwh,eur}], batt_kwh_as[], pv_pan_as[]
# =============================================================================
def _tl_batt_pick(series, kwh, max_kva, crate=2.0):
    """Kies de omvormer voor deze batterij-kWh: vereist vermogen = kWh / C-rate (C=2 ⇒ 2-uurs
    batterij), dan de KLEINSTE beschikbare kVA die NET GROTER is (≥) — binnen de fasegrens.
    Haalt geen enkele optie de vereiste power, dan de grootste beschikbare. Zo shaaft een grotere
    batterij ook een hógere piek (i.p.v. altijd de goedkoopste = 5 kVA)."""
    if kwh <= 0:
        return {'kva': 0, 'kwh': 0, 'eur': 0}
    cand = [b for b in series if int(b['kwh']) == int(kwh) and float(b['kva']) <= float(max_kva)]
    if not cand:
        return None                      # past niet op deze aansluiting
    cand.sort(key=lambda b: float(b['kva']))
    req = float(kwh) / (float(crate) if crate and float(crate) > 0 else 2.0)   # vereist omvormervermogen (kW)
    for b in cand:
        if float(b['kva']) >= req:
            return b
    return cand[-1]                      # geen enkele haalt de vereiste power → grootste beschikbare

def _tl_grp_sum(g):
    """Totaal van één factuurgroep (A..E). De groep bevat een reeds-berekend '_subtotaal'-veld
    (som van de componenten) NAAST de losse componenten; gebruik dat om dubbeltelling te vermijden.
    Fallback: som enkel de niet-onderstreepte (echte component-)velden."""
    if not isinstance(g, dict):
        return 0.0
    if '_subtotaal' in g:
        try:
            return float(g['_subtotaal'])
        except (TypeError, ValueError):
            pass
    tot = 0.0
    for k, v in g.items():
        if isinstance(k, str) and k.startswith('_'):
            continue
        try:
            tot += float(v)
        except (TypeError, ValueError):
            pass
    return tot

def _tl_detail(res, rte_pct):
    """Compacte factuur- + energiebalans-detail per anker (null-safe).
    Energie-splitsing: verbruik naar bron (PV/net, al dan niet via batterij) en
    PV-productie naar bestemming (direct/batterij/injectie)."""
    jf = (res.get('jaarfactuur') or {})
    grp = jf.get('groepen') or {}
    _A = grp.get('A_energiekost') or {}
    # v1.13.2: GSC + WKK-certificaten apart uit groep A lichten (blijven ONDERDEEL van A;
    # de client toont "Energie (leverancier)" = A − certificaten en de certificaten als
    # eigen lijn, zodat de sub-lijnen nog steeds naar het A-subtotaal sommeren).
    _cert = float(_A.get('gsc', 0.0) or 0.0) + float(_A.get('wkk', 0.0) or 0.0)
    factuur = {
        'A_energie':      round(_tl_grp_sum(_A), 1),
        'A_certificaten': round(_cert, 1),           # GSC + WKK (deelverzameling van A_energie)
        'B_afname':    round(_tl_grp_sum(grp.get('B_netgebruik_afname')), 1),
        'C_injectie':  round(_tl_grp_sum(grp.get('C_netgebruik_injectie')), 1),
        'D_transport': round(_tl_grp_sum(grp.get('D_transport')), 1),
        'E_heffingen': round(_tl_grp_sum(grp.get('E_heffingen')), 1),
        'subtotaal':   round(float(jf.get('subtotaal_excl_btw') or 0), 1),
    }
    k = res.get('kpi') or {}
    def _f(key):
        try:
            return max(0.0, float(k.get(key, 0) or 0))
        except (TypeError, ValueError):
            return 0.0
    afname     = _f('totaal_afname_mwh')
    pv_prod    = _f('totaal_pv_mwh')
    pv_direct  = _f('pv_direct_zelfverbruik_mwh')
    pv_batt    = _f('pv_naar_batterij_mwh')
    pv_inj     = _f('pv_injectie_mwh')
    ontladen   = _f('energie_ontladen_mwh')       # geleverde batterij-ontlading
    rte = (rte_pct / 100.0) if rte_pct else 0.9
    laden_in = (ontladen / rte) if rte > 0 else ontladen   # bruto in de batterij geladen
    laden_pv = min(pv_batt, laden_in)
    laden_net = max(0.0, laden_in - laden_pv)
    # Ontlading pro-rata naar herkomst (PV vs net):
    ontlaad_pv  = (ontladen * (laden_pv / laden_in)) if laden_in > 1e-9 else 0.0
    ontlaad_net = max(0.0, ontladen - ontlaad_pv)
    net_direct = max(0.0, afname - pv_direct - ontladen)   # rest = net rechtstreeks naar de last
    energie = {
        'afname_mwh': round(afname, 3), 'pv_prod_mwh': round(pv_prod, 3),
        'verbruik': {'pv_direct': round(pv_direct, 3), 'pv_batt': round(ontlaad_pv, 3),
                     'net_direct': round(net_direct, 3), 'net_batt': round(ontlaad_net, 3)},
        'productie': {'pv_direct': round(pv_direct, 3), 'pv_batt': round(pv_batt, 3),
                      'pv_inj': round(pv_inj, 3)},
        'pct_zelfconsumptie': round(float(k.get('pct_zelfconsumptie', 0) or 0), 1),
        'pct_zelfvoorziening': round(float(k.get('pct_zelfvoorziening', 0) or 0), 1),
    }
    return factuur, energie

def _tl_cell_compute(base, ctx, bkwh, pan):
    """Bereken één anker-cel (dispatch + factuur/energie-detail). GEEN besparing/ref hier
    (die is cross-cel; de aanroeper vult ze in). Herbruikt door de sequentiële lus én de
    server-side parallelle orkestratie (single-cell modus)."""
    import copy
    series = ctx['series']; max_kva = ctx['max_kva']; paneel_wp = ctx['paneel_wp']
    pv_kost = ctx['pv_kost']; dod = ctx['dod']; rte = ctx['rte']; crate = ctx.get('crate', 2.0)
    laadpleinen = ctx['laadpleinen']; ev_mwh_tot = ctx['ev_mwh_tot']; gebouw_mwh = ctx['gebouw_mwh']
    bt = _tl_batt_pick(series, bkwh, max_kva, crate)
    capex = (bt['eur'] if bt else 0) + (pan * paneel_wp / 1000.0) * pv_kost
    cell = {'battKwh': bkwh, 'pvPan': pan, 'kva': (bt['kva'] if bt else None),
            'capex': capex, 'kost': None, 'besparing': None, 'rendement': None,
            'eurMwh': None, 'ev_mwh': None, 'ref_kost': None, 'piek_kw': None, 'factuur': None, 'energie': None}
    if bt is None:
        return cell                              # batterij past niet op deze aansluiting
    try:
        a = copy.deepcopy(base)
        a['batterij'] = {'kwh': bkwh, 'kw': (bt['kva'] if bkwh > 0 else 0),
                         'dod_pct': dod, 'rte_pct': rte, 'capex_eur': bt['eur'], 'max_cycli': 8000}
        a.setdefault('pv', {})
        a['pv'] = dict(a.get('pv') or {})
        a['pv']['kwp'] = float(a['pv'].get('kwp', 0) or 0) + (pan * paneel_wp / 1000.0)
        a['laadpleinen'] = copy.deepcopy(laadpleinen)
        a.setdefault('bsp', {}); a['bsp'] = dict(a.get('bsp') or {}); a['bsp']['actief'] = False
        a['geen_arbitrage'] = False
        a['geen_aansluiting_verhoging'] = True
        a['_simuleer_enkel'] = True
        res = run_simulation(a)
        kost = float(((res.get('jaarfactuur') or {}).get('subtotaal_excl_btw')) or 0)
        evm = float(((res.get('laadplein') or {}).get('ev_last_mwh')) or ev_mwh_tot)
        tot_mwh = max(1e-6, gebouw_mwh + evm)
        cell['kost'] = round(kost, 1)
        cell['eurMwh'] = round(kost / tot_mwh, 2)
        cell['ev_mwh'] = round(evm, 3)
        try:
            _piek = float(((res.get('jaarfactuur') or {}).get('jaarpiek_afname_kw')) or 0)
            cell['piek_kw'] = round(_piek, 1) if _piek > 0 else None
        except (TypeError, ValueError):
            cell['piek_kw'] = None
        try:
            cell['factuur'], cell['energie'] = _tl_detail(res, rte)
        except Exception as e:
            log.warning(f"thuisladen detail {bkwh}kWh/{pan}p faalde: {e}")
    except Exception as e:
        log.warning(f"thuisladen anker {bkwh}kWh/{pan}p faalde: {e}")
    return cell


def _tl_build_context(inp):
    """Gemeenschappelijke context (laadpleinen, income, parameters) voor de volledige lus én de single-cell modus."""
    base = inp.get('base') or {}
    tl = inp.get('thuisladen') or {}
    wagens = tl.get('wagens') or []
    referentiekost = float(tl.get('referentiekost', 0) or 0)
    creg_mwh = float(tl.get('creg_eur_mwh', 322) or 322)
    diesel_100 = float(tl.get('diesel_100km', 9) or 9)
    pv_kost = float(tl.get('pv_kost', 500) or 500)
    paneel_wp = float(tl.get('paneel_wp', 450) or 450)
    laadverm = float(tl.get('laadvermogen_basis', 4) or 4)
    max_kva = float(tl.get('max_kva', 25) or 25)
    dod = float(tl.get('batt_dod', 90) or 90)
    rte = float(tl.get('batt_rte', 90) or 90)
    crate = float(tl.get('batt_crate', 2) or 2)   # omvormer-sizing: kW = kWh / C-rate
    series = tl.get('batt_series') or []
    batt_as = tl.get('batt_kwh_as') or [0, 5, 10, 15, 20, 25]
    pv_as = tl.get('pv_pan_as') or [0, 10, 20, 30, 40]

    piek = float(base.get('aansluiting', {}).get('max_afname_kw_hard', max_kva) or max_kva)
    home_kw = max(0.5, min(laadverm, max_kva - min(piek, max_kva - 0.5)))
    if home_kw <= 0.5:
        home_kw = laadverm

    laadpleinen = []
    creg_income = 0.0; diesel_income = 0.0; ev_mwh_tot = 0.0
    for i, w in enumerate(wagens):
        km = float(w.get('km', 0) or 0); kwhkm = float(w.get('kwhkm', 0) or 0)
        mwh = km * kwhkm / 1000.0
        ev_mwh_tot += mwh
        wd_s = float(w.get('wd_start', 19) or 0); wd_e = float(w.get('wd_eind', 7) or 7)
        we_s = float(w.get('we_start', 0) or 0);  we_e = float(w.get('we_eind', 24) or 24)
        laadpleinen.append({
            'naam': 'Wagen ' + str(i + 1) + ' (weekdag)', 'voertuigtype': 'personenwagen', 'aantal': 1,
            'km_per_jaar': km * 5.0 / 7.0, 'kwh_per_km': kwhkm,
            'venster_start': wd_s, 'venster_eind': wd_e, 'dagen_per_week': 5, 'cap_kw': home_kw, 'laadpunten': [],
        })
        laadpleinen.append({
            'naam': 'Wagen ' + str(i + 1) + ' (weekend)', 'voertuigtype': 'personenwagen', 'aantal': 1,
            'km_per_jaar': km * 2.0 / 7.0, 'kwh_per_km': kwhkm,
            'venster_start': we_s, 'venster_eind': we_e, 'dagen_per_week': 2, 'cap_kw': home_kw, 'laadpunten': [],
        })
        if w.get('creg'):
            creg_income += mwh * creg_mwh
        else:
            diesel_income += (km / 100.0) * diesel_100

    gebouw_mwh = float(base.get('jaarverbruik_mwh', 0) or 0)
    return {
        'base': base, 'series': series, 'max_kva': max_kva, 'paneel_wp': paneel_wp, 'pv_kost': pv_kost,
        'dod': dod, 'rte': rte, 'crate': crate, 'laadpleinen': laadpleinen, 'ev_mwh_tot': ev_mwh_tot, 'gebouw_mwh': gebouw_mwh,
        'referentiekost': referentiekost, 'creg_income': creg_income, 'diesel_income': diesel_income,
        'home_kw': home_kw, 'batt_as': batt_as, 'pv_as': pv_as,
    }


def run_thuisladen(inp: dict) -> dict:
    # SINGLE-CELL MODUS: server.js orkestreert de 30 dispatches PARALLEL (elk een eigen spawn,
    # gecapt op sim_max_parallel) door per cel _tl_cell in te sturen. Zo blijft de HTTP-call snel
    # (i.p.v. één trage sequentiële Python-lus die de client-time-out haalt).
    _cell = inp.get('_tl_cell')
    if isinstance(_cell, dict):
        ctx = _tl_build_context(inp)
        cell = _tl_cell_compute(ctx['base'], ctx, float(_cell.get('bkwh', 0) or 0), float(_cell.get('pan', 0) or 0))
        return {
            'cell': cell,
            'income': {'referentiekost': ctx['referentiekost'], 'creg': round(ctx['creg_income'], 1), 'diesel': round(ctx['diesel_income'], 1)},
            'ev_mwh': round(ctx['ev_mwh_tot'], 3), 'home_kw': round(ctx['home_kw'], 2),
        }

    # VOLLEDIGE LUS (fallback / backward-compat): sequentieel alle ankers in dit ene proces.
    ctx = _tl_build_context(inp)
    base = ctx['base']; batt_as = ctx['batt_as']; pv_as = ctx['pv_as']
    # BESPARINGSDEFINITIE (Johan 16-08): referentie = kost (gebouw + laden) ZONDER PV/batterij = de 0/0-cel.
    #   besparing[b,pv] = kost[0,0] - kost[b,pv]. CREG/diesel vallen uit het verschil (info in 'income').
    ref_kost = None
    anchors = []
    for bkwh in batt_as:
        for pan in pv_as:
            cell = _tl_cell_compute(base, ctx, bkwh, pan)
            if bkwh == 0 and pan == 0 and cell.get('kost') is not None:
                ref_kost = cell['kost']
            if ref_kost is not None and cell.get('kost') is not None:
                besp = ref_kost - cell['kost']
                cell['ref_kost'] = round(ref_kost, 1)
                cell['besparing'] = round(besp, 1)
                cell['rendement'] = round((besp / cell['capex'] * 100.0) if cell['capex'] > 0 else (999.0 if besp > 0 else 0.0), 2)
            anchors.append(cell)

    return {
        'anchors': anchors,
        'grid': {'batt_kwh_as': batt_as, 'pv_pan_as': pv_as},
        'referentie_kost': round(ref_kost, 1) if ref_kost is not None else None,
        'income': {'referentiekost': ctx['referentiekost'], 'creg': round(ctx['creg_income'], 1), 'diesel': round(ctx['diesel_income'], 1)},
        'ev_mwh': round(ctx['ev_mwh_tot'], 3), 'home_kw': round(ctx['home_kw'], 2), 'runs': len(anchors),
    }


def main():
    try:
        inp = json.load(sys.stdin)
    except Exception as e:
        log.error(f"Kon input-JSON niet lezen: {e}")
        sys.exit(1)

    # Kies modus: analyse, thuisladen of simulatie
    modus = inp.get('_modus', 'simulatie')

    try:
        if modus == 'analyse':
            out = analyseer_pieken_en_arbitrage(inp)
        elif modus == 'thuisladen':
            out = run_thuisladen(inp)
        else:
            out = run_simulation(inp)
    except Exception as e:
        log.error(f"Verwerking gefaald: {e}", exc_info=True)
        sys.exit(2)

    json.dump(out, sys.stdout, indent=2, default=str)


if __name__ == '__main__':
    main()
