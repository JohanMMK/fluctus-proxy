'use strict';
// ─────────────────────────────────────────────────────────────────────────────
// Microsoft Graph inbound-intake voor het gratis energie-abonnement (Slice 1).
// Leest ongelezen mails MET bijlagen uit de M365-mailbox (GRAPH_MAILBOX) via de
// client-credentials-flow (app-only). Volledig GEGUARD: zonder de vier ENV-vars is
// graphEnabled() false en doet de module niets. Geen enkele bestaande flow raakt gewijzigd.
//
// Vereiste ENV (door Johan te zetten na Azure-app-registratie + M365-mailbox):
//   GRAPH_TENANT_ID, GRAPH_CLIENT_ID, GRAPH_CLIENT_SECRET, GRAPH_MAILBOX (bv. energiekompas@fluctus.net)
// Azure app-permissions (Application): Mail.Read + Mail.ReadWrite (markeer gelezen) [+ Mail.Send indien we via Graph mailen].
// ─────────────────────────────────────────────────────────────────────────────

const _env = (k) => String(process.env[k] || '').trim();   // trim: mobiel plakt soms een spatie/enter mee → brak URL/credentials (HTTP 400)
function graphEnabled() {
  return !!(_env('GRAPH_TENANT_ID') && _env('GRAPH_CLIENT_ID') && _env('GRAPH_CLIENT_SECRET') && _env('GRAPH_MAILBOX'));
}

// v15.301.0 (Johan 15-10): tweede Graph-profiel 'fluctus' (app-registratie in de fluctus.net-tenant) om CONCEPTEN rechtstreeks
//   in johan@fluctus.net te zetten (tijdlog-digest, concept-mail met rapport). ENV: TIJDLOG_GRAPH_TENANT_ID / _CLIENT_ID /
//   _CLIENT_SECRET (alias FLUCTUS_GRAPH_*). Zonder die ENV blijft alles op het hoofdprofiel (GRAPH_*).
function _creds(profiel) {
  if (profiel === 'ecs') {   // v15.579.0 (Johan 15-12): derde profiel 'ecs' — app «ECS-Mail-Integration» in de tenant van ECS-POWER (dossiers@ecs-power.be)
    return { tenant: _env('ECS_GRAPH_TENANT_ID'), clientId: _env('ECS_GRAPH_CLIENT_ID'), secret: _env('ECS_GRAPH_CLIENT_SECRET'), pre: 'ECS_GRAPH_' };
  }
  if (profiel === 'fluctus') {
    const p = (k) => _env('TIJDLOG_GRAPH_' + k) || _env('FLUCTUS_GRAPH_' + k);
    return { tenant: p('TENANT_ID'), clientId: p('CLIENT_ID'), secret: p('CLIENT_SECRET'), pre: 'TIJDLOG_GRAPH_' };
  }
  return { tenant: _env('GRAPH_TENANT_ID'), clientId: _env('GRAPH_CLIENT_ID'), secret: _env('GRAPH_CLIENT_SECRET'), pre: 'GRAPH_' };
}
function fluctusGraphEnabled() { const c = _creds('fluctus'); return !!(c.tenant && c.clientId && c.secret); }
const _toks = {};
async function getToken(profiel) {
  const prof = (profiel === 'fluctus' || profiel === 'ecs') ? profiel : 'main';
  const _tok = _toks[prof] || { value: null, exp: 0 };
  if (_tok.value && Date.now() < _tok.exp - 60000) return _tok.value;
  const c = _creds(prof), tenant = c.tenant, clientId = c.clientId, secret = c.secret;
  const ontbreekt = [];
  if (!tenant) ontbreekt.push(c.pre + 'TENANT_ID');
  if (!clientId) ontbreekt.push(c.pre + 'CLIENT_ID');
  if (!secret) ontbreekt.push(c.pre + 'CLIENT_SECRET');
  if (ontbreekt.length) throw new Error('Graph token faalde: ontbrekende/lege ENV: ' + ontbreekt.join(', '));
  const url = `https://login.microsoftonline.com/${encodeURIComponent(tenant)}/oauth2/v2.0/token`;
  const body = new URLSearchParams({
    client_id: clientId, client_secret: secret,
    scope: 'https://graph.microsoft.com/.default', grant_type: 'client_credentials',
  });
  const r = await fetch(url, { method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' }, body });
  if (!r.ok) {
    const raw = await r.text().catch(() => '');
    let detail = raw.slice(0, 400);
    try { const j = JSON.parse(raw); detail = (j.error || '') + (j.error_description ? (': ' + String(j.error_description).split(/\r?\n/)[0]) : ''); } catch (e) {}
    throw new Error('Graph token (' + prof + ') faalde: HTTP ' + r.status + (detail ? ' — ' + detail.slice(0, 300) : ' (leeg antwoord — controleer of ' + c.pre + 'TENANT_ID/CLIENT_ID geen spatie of extra teken bevat)'));
  }
  const j = await r.json();
  _toks[prof] = { value: j.access_token, exp: Date.now() + (Number(j.expires_in) || 3600) * 1000 };
  return _toks[prof].value;
}

async function _g(path, opts, profiel) {
  const tok = await getToken(profiel);
  const o = Object.assign({}, opts || {});
  const headers = Object.assign({ Authorization: 'Bearer ' + tok, 'Content-Type': 'application/json' }, o.headers || {});
  return fetch('https://graph.microsoft.com/v1.0' + path, Object.assign(o, { headers }));
}

// Ongelezen mails MET bijlagen (max 25), oudste eerst.
// LET OP: Graph mail-messages weigert $filter (isRead/hasAttachments) SAMEN met $orderby=receivedDateTime
// ("InefficientFilter — restriction or sort order too complex"). Daarom halen we hier GEEN $orderby op en
// sorteren we oudste-eerst in code. (v15.142.1)
async function fetchUnread() {
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  const q = `/users/${mb}/messages?$filter=isRead eq false and hasAttachments eq true`
    + `&$select=id,subject,from,receivedDateTime&$top=25`;
  const r = await _g(q);
  if (!r.ok) throw new Error('Graph fetchUnread: HTTP ' + r.status + ' ' + (await r.text()).slice(0, 200));
  const j = await r.json();
  return (j.value || []).map(m => ({
    id: m.id, subject: m.subject || '',
    from: (m.from && m.from.emailAddress && m.from.emailAddress.address) || '',
    ontvangen: m.receivedDateTime || '',
  })).sort((a, b) => (a.ontvangen < b.ontvangen ? -1 : a.ontvangen > b.ontvangen ? 1 : 0));   // oudste eerst, client-side
}

// Factuur-bijlagen van één mail als [{ base64, mediaType, fileName }] — PDF én foto's (jpeg/png/webp/gif). (v15.239)
async function getPdfAttachments(msgId) {
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  // GEEN $select: contentBytes bestaat niet op het polymorfe base-type 'attachment' → $select met contentBytes gaf HTTP 400.
  // Zonder $select geeft Graph de volledige bijlage terug, inclusief contentBytes voor fileAttachments. (v15.142.3)
  const r = await _g(`/users/${mb}/messages/${encodeURIComponent(msgId)}/attachments`);
  if (!r.ok) throw new Error('Graph attachments: HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  const j = await r.json();
  // v15.239 (Johan): accepteer OOK foto-bijlagen (jpeg/png/webp/gif), niet enkel PDF — een gemailde factuur is vaak een
  //   gsm-foto/scan. Per bijlage het juiste mediaType doorgeven (factuurExtract aanvaardt pdf + deze image-types).
  //   Inline-bijlagen (handtekening-logo's e.d.) worden uitgesloten zodat enkel de echte factuur-scan naar de extractor gaat.
  const _mtVan = (a) => {
    const ct = String(a.contentType || '').toLowerCase();
    if (ct === 'application/pdf') return 'application/pdf';
    if (ct === 'image/jpg' || ct === 'image/jpeg') return 'image/jpeg';
    if (ct === 'image/png' || ct === 'image/webp' || ct === 'image/gif') return ct;
    const n = String(a.name || '').toLowerCase();
    if (/\.pdf$/.test(n)) return 'application/pdf';
    if (/\.jpe?g$/.test(n)) return 'image/jpeg';
    if (/\.png$/.test(n)) return 'image/png';
    if (/\.webp$/.test(n)) return 'image/webp';
    if (/\.gif$/.test(n)) return 'image/gif';
    return null;
  };
  // v15.310.0 (Johan 16-10): grote factuurscans zonder contentBytes in de lijst → inhoud apart via /attachments/{id}/$value (max 20 MB).
  const kand = (j.value || [])
    .filter(a => String(a['@odata.type'] || '').indexOf('fileAttachment') >= 0 && !a.isInline && (a.contentBytes || (a.id && !(+a.size > 20 * 1024 * 1024))))
    .map(a => ({ a, mt: _mtVan(a) }))
    .filter(x => x.mt);
  const uit = [];
  for (const x of kand) {
    let b64 = x.a.contentBytes || null;
    if (!b64) {
      try {
        const rv = await _g(`/users/${mb}/messages/${encodeURIComponent(msgId)}/attachments/${encodeURIComponent(x.a.id)}/$value`, { headers: { 'Content-Type': 'application/octet-stream' } });
        if (rv.ok) b64 = Buffer.from(await rv.arrayBuffer()).toString('base64');
      } catch (e) { console.warn('[graph] factuur-bijlage $value faalde: ' + e.message); }
    }
    if (b64) uit.push({ base64: b64, mediaType: x.mt, fileName: x.a.name || 'factuur' });
  }
  return uit;
}

// v15.142.4: recente mails MET bijlage, ONAFHANKELIJK van gelezen/ongelezen (robuuste intake met durabel watermerk
// in server.js). GEEN $filter/$orderby → vermijdt de Graph "InefficientFilter"-valkuil volledig: we halen de 50
// nieuwste berichten op (Graph geeft ze standaard op receivedDateTime aflopend), filteren hasAttachments client-side
// en sorteren oudste-eerst. Het datum-venster + de verwerkt-lijst worden server-side toegepast.
async function fetchRecent() {
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  // v15.184: enkel de INBOX (niet de hele mailbox) → een naar 'Verwerkt' verplaatste mail valt uit de fetch en
  //   kan dus fysiek niet meer opnieuw verwerkt worden (belt-and-suspenders bovenop de verwerkt-lijst + in-proces dedup).
  const q = `/users/${mb}/mailFolders/inbox/messages?$select=id,subject,from,receivedDateTime,hasAttachments,ccRecipients,toRecipients&$top=50`;   // v15.408.0: + cc (factuurcheck) · 15.433.0: + to (partner-alias Betere Lader)
  // 15.437.0 (Johan 18-11): Exchange zet een alias van dezelfde mailbox (dieteren@ → dossier@) in toRecipients om naar het hoofdadres →
  //   de partner-alias werd nooit herkend. De ruwe headers (To, Delivered-To, X-Original-To, Received … for <…>) bewaren het adres zoals
  //   het getypt werd. Eerst MET headers; lukt dat niet, terugval zonder (de intake mag hier nooit op breken).
  let r = await _g(q.replace('toRecipients&', 'toRecipients,internetMessageHeaders&'));
  if (!r.ok) r = await _g(q);
  if (!r.ok) throw new Error('Graph fetchRecent: HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  const j = await r.json();
  const _hdrAdr = (hs) => { const uit = []; try { for (const h of (Array.isArray(hs) ? hs : [])) { const n = String(h && h.name || '').toLowerCase();
      if (!/^(to|cc|delivered-to|x-original-to|x-forwarded-to|envelope-to|x-envelope-to|x-ms-exchange-organization-originalenveloperecipients|received)$/.test(n)) continue;
      const v = String(h.value || ''); const re = n === 'received' ? /for\s+<?([^\s<>;"]+@[^\s<>;"]+)>?/gi : /([A-Za-z0-9._%+'-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})/g; let mm;
      while ((mm = re.exec(v))) uit.push(String(mm[1]).toLowerCase().replace(/[>;,]+$/, '')); } } catch (e) {} return uit; };
  // v15.185: ALLE Inbox-mails (niet enkel met bijlage) → de sweep kan zo triageren (facturen → Verwerkt, rest → Andere).
  return (j.value || [])
    .map(m => ({
      id: m.id, subject: m.subject || '',
      from: (m.from && m.from.emailAddress && m.from.emailAddress.address) || '',
      ontvangen: m.receivedDateTime || '',
      heeftBijlage: !!m.hasAttachments,
      to: Array.from(new Set((m.toRecipients || []).map(x => x && x.emailAddress && x.emailAddress.address).filter(Boolean).map(a => String(a).toLowerCase()).concat(_hdrAdr(m.internetMessageHeaders)))),   // 15.433.0 · 15.437.0: + adressen uit de ruwe headers (alias)
      cc: (m.ccRecipients || []).map(x => x && x.emailAddress && x.emailAddress.address).filter(a => a && a.toLowerCase() !== String(_env('GRAPH_MAILBOX')).toLowerCase()),
    }))
    .sort((a, b) => (a.ontvangen < b.ontvangen ? -1 : a.ontvangen > b.ontvangen ? 1 : 0));
}

async function markRead(msgId) {
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  const r = await _g(`/users/${mb}/messages/${encodeURIComponent(msgId)}`, { method: 'PATCH', body: JSON.stringify({ isRead: true }) });
  return r.ok;
}

// v15.184/185: submappen onder de Inbox ('Verwerkt' = afgehandelde facturen, 'Andere' = bekeken niet-factuur). Verwerkte
// mails worden hierheen verplaatst zodat de poller (fetchRecent, enkel Inbox) ze nooit meer oppikt en de Inbox leeg blijft.
// Robuust tegen elke staat/cache-lag. Vereist Mail.ReadWrite (zelfde als markRead). Folder-id's per naam gecachet.
const _folderIds = {};
async function ensureFolder(name) {
  const key = String(name).toLowerCase();
  if (_folderIds[key]) return _folderIds[key];
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  const r = await _g(`/users/${mb}/mailFolders/inbox/childFolders?$select=id,displayName&$top=100`);
  if (r.ok) { const j = await r.json(); const f = (j.value || []).find(x => String(x.displayName || '').toLowerCase() === key); if (f) { _folderIds[key] = f.id; return f.id; } }
  const c = await _g(`/users/${mb}/mailFolders/inbox/childFolders`, { method: 'POST', body: JSON.stringify({ displayName: name }) });
  if (!c.ok) throw new Error('Graph ensureFolder(' + name + '): HTTP ' + c.status + ' ' + (await c.text().catch(() => '')).slice(0, 200));
  const cj = await c.json(); _folderIds[key] = cj.id; return cj.id;
}
// Verplaats één mail naar een submap onder de Inbox. Move geeft een NIEUW message-id terug; we gebruiken het niet verder.
async function moveToFolder(msgId, name) {
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  const dest = await ensureFolder(name);
  const r = await _g(`/users/${mb}/messages/${encodeURIComponent(msgId)}/move`, { method: 'POST', body: JSON.stringify({ destinationId: dest }) });
  if (!r.ok) throw new Error('Graph moveToFolder(' + name + '): HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  return true;
}
// 15.537.0: berichten in een submap onder de Inbox (id, afzender, ontvangsttijd) — voor het herstel van opgegeven mails.
async function mapBerichten(name, top = 200) {
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  const f = await ensureFolder(name);
  const r = await _g(`/users/${mb}/mailFolders/${encodeURIComponent(f)}/messages?$select=id,subject,from,receivedDateTime&$top=${Math.min(+top || 200, 500)}`);
  if (!r.ok) throw new Error('Graph mapBerichten(' + name + '): HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  const j = await r.json();
  return (j.value || []).map(m => ({ id: m.id, subject: m.subject || '', from: (m.from && m.from.emailAddress && m.from.emailAddress.address) || '', ontvangen: m.receivedDateTime || '' }));
}
async function naarInbox(msgId) {
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  const r = await _g(`/users/${mb}/messages/${encodeURIComponent(msgId)}/move`, { method: 'POST', body: JSON.stringify({ destinationId: 'inbox' }) });
  if (!r.ok) throw new Error('Graph naarInbox: HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  return true;
}
async function moveToVerwerkt(msgId) { return moveToFolder(msgId, 'Verwerkt'); }   // back-compat

// v15.157: KLANTMAIL VIA GRAPH — verstuur vanuit de EK-mailbox zelf (energiekompas@fluctus.net). Dit is een échte
// mail uit de mailbox (geen List-Unsubscribe/"mailinglijst"-banner zoals bij Brevo), passend bij "reactie op de klant".
// Vereist Azure app-permission Mail.Send. to = string of [strings]. Gooit bij HTTP-fout zodat de caller kan terugvallen.
// v15.161.2 (2026-09-23, redeploy-forced om Railway COPY-cache te busten): idem v15.161.1.
// v15.161.1: KOGELVRIJE CHARSET — de HTML-body werd bij sommige ontvangers als verkeerde charset gerenderd
// (dubbele mis-encoding → mojibake op € ± → én accenten in klantnamen). Oplossing: elke niet-ASCII codepoint
// omzetten naar een numerieke HTML-entiteit (&#NNN;). De payload is dan pure ASCII en dus immuun voor ELKE
// charset-interpretatie. Array.from splitst per codepoint (surrogate-safe voor eventuele emoji). Plus expliciete
// UTF-8 meta als het fragment geen eigen <html>-document is.
function _htmlNaarAscii(s) {
  return Array.from(String(s == null ? '' : s))
    .map(ch => { const cp = ch.codePointAt(0); return cp > 127 ? '&#' + cp + ';' : ch; })
    .join('');
}
function _geenEuroSymbool(s) { return (s == null) ? s : String(s).replace(/€\s*/g, 'EUR '); }
async function sendMail(to, subject, htmlContent, textContent, attachments, opts) {
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  // v15.190 (Johan): NOOIT het €-symbool in uitgaande mail (mojibake). Vervang aan de verzend-grens door "EUR ".
  subject = _geenEuroSymbool(subject); htmlContent = _geenEuroSymbool(htmlContent); textContent = _geenEuroSymbool(textContent);
  const lijst = (Array.isArray(to) ? to : [to]).filter(Boolean).map(a => ({ emailAddress: { address: String(a) } }));
  if (!lijst.length) throw new Error('sendMail: geen geldige ontvanger');
  let body;
  if (htmlContent) {
    const ascii = _htmlNaarAscii(htmlContent);
    const html = /^\s*<(!doctype|html)[\s>]/i.test(ascii)
      ? ascii
      : `<!DOCTYPE html><html><head><meta charset="utf-8"></head><body>${ascii}</body></html>`;
    body = { contentType: 'HTML', content: html };
  } else {
    body = { contentType: 'Text', content: String(textContent || '') };
  }
  const message = {
    subject: String(subject || ''),
    body,
    toRecipients: lijst,
  };
  // v15.221 (Johan): optionele afwijkende afzender (From) — bv. noreply@energie-compas.eu, verstuurd via de
  // GRAPH_MAILBOX (dossier@) met SendAs-recht op dat adres. Zonder SendAs geeft Graph een fout → de caller
  // valt terug op Brevo (die met hetzelfde @energie-compas.eu-afzenderadres mailt).
  if (opts && opts.from) message.from = { emailAddress: { address: String(opts.from) } };
  // 15.540.0 (Johan 10-12): optionele cc (bv. EME-offerteaanvraag met Johan van ECS in kopie)
  if (opts && Array.isArray(opts.cc) && opts.cc.length) message.ccRecipients = opts.cc.filter(Boolean).map(a => ({ emailAddress: { address: String(a) } }));
  // 15.462.0 (Johan 20-11): afzendernaam per mail (bv. «Betere Lader») — zelfde adres (dossier@), andere weergavenaam.
  //   Exchange kan de naam van de eigen mailbox overschrijven; dan blijft het de mailboxnaam (geen fout).
  if (opts && opts.from_naam) message.from = { emailAddress: { address: String(opts.from || _env('GRAPH_MAILBOX')), name: String(opts.from_naam) } };
  // v15.163: optionele bijlagen (bv. klantrapport-PDF). contentBytes = kale base64 (geen data:-prefix).
  if (Array.isArray(attachments) && attachments.length) {
    message.attachments = attachments.filter(a => a && a.contentBytes).map(a => ({
      '@odata.type': '#microsoft.graph.fileAttachment',
      name: String(a.name || 'bijlage.pdf'),
      contentType: String(a.contentType || 'application/pdf'),
      contentBytes: String(a.contentBytes)
    }));
  }
  const r = await _g(`/users/${mb}/sendMail`, { method: 'POST', body: JSON.stringify({ message, saveToSentItems: true }) });
  if (!r.ok && r.status !== 202) throw new Error('Graph sendMail: HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  return { sent: true };
}

// Opstart-marker: zo is in de Railway-deploy-log meteen te zien welke graph-inbound-versie effectief draait.
try { console.log('[graph-inbound] module v15.239.0 geladen — foto-bijlagen (jpeg/png/webp/gif) + PDF ACTIEF; inline uitgesloten'); } catch (e) {}

// v15.269.0 (Johan): tekst van één mail in de eigen dossier-mailbox (platte tekst). uniqueBody = enkel het nieuwe deel
//   (zonder geciteerde thread); body = alles. Ophalen VÓÓR het verplaatsen (een verplaatste mail krijgt een nieuwe id).
async function getBody(msgId) {
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  const r = await _g(`/users/${mb}/messages/${encodeURIComponent(msgId)}?$select=uniqueBody,body`, { headers: { Prefer: 'outlook.body-content-type="text"' } });
  if (!r.ok) throw new Error('Graph body: HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  const j = await r.json();
  return { uniek: (j.uniqueBody && j.uniqueBody.content) || '', volledig: (j.body && j.body.content) || '' };
}

// v15.298.0 (Johan 15-10): CONCEPT-MAIL (draft) in een opgegeven mailbox, met PDF-bijlage. Wordt NIET verstuurd —
//   de gebruiker kijkt het concept na in Outlook en verstuurt zelf. Bijlage < 3 MB → gewone fileAttachment;
//   groter (≤ 25 MB) → upload-sessie in stukken. Vereist Mail.ReadWrite (application) op die mailbox.
async function createDraft(mailbox, to, subject, html, attachments, opts) {
  const prof = (opts && opts.profiel) === 'fluctus' ? 'fluctus' : undefined;   // v15.301.0
  const mb = encodeURIComponent(String(mailbox || _env('GRAPH_MAILBOX')));
  const lijst = (Array.isArray(to) ? to : (to ? [to] : [])).filter(Boolean).map(a => ({ emailAddress: { address: String(a) } }));
  const msg = { subject: String(subject || ''), body: { contentType: 'HTML', content: String(html || '') }, toRecipients: lijst };
  const r = await _g(`/users/${mb}/messages`, { method: 'POST', body: JSON.stringify(msg) }, prof);
  if (!r.ok) throw new Error('Graph draft: HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  const m = await r.json();
  const res = { id: m.id, webLink: m.webLink || null, mailbox: decodeURIComponent(mb), attached: 0, attach_error: null };
  for (const a of (Array.isArray(attachments) ? attachments : [])) {
    if (!a || !a.contentBytes) continue;
    try {
      const buf = Buffer.from(String(a.contentBytes), 'base64');
      const name = String(a.name || 'bijlage.pdf'), ct = String(a.contentType || 'application/pdf');
      if (buf.length < 2.9 * 1024 * 1024) {
        const ra = await _g(`/users/${mb}/messages/${encodeURIComponent(m.id)}/attachments`, { method: 'POST',
          body: JSON.stringify(Object.assign({ '@odata.type': '#microsoft.graph.fileAttachment', name, contentType: ct, contentBytes: buf.toString('base64') },
            a.isInline && a.contentId ? { isInline: true, contentId: String(a.contentId) } : {})) }, prof);   // v15.355.0: inline-afbeelding (cid:)
        if (!ra.ok) throw new Error('HTTP ' + ra.status + ' ' + (await ra.text().catch(() => '')).slice(0, 200));
      } else {
        const rs = await _g(`/users/${mb}/messages/${encodeURIComponent(m.id)}/attachments/createUploadSession`, { method: 'POST',
          body: JSON.stringify({ AttachmentItem: { attachmentType: 'file', name, size: buf.length, contentType: ct } }) }, prof);
        if (!rs.ok) throw new Error('uploadSession HTTP ' + rs.status + ' ' + (await rs.text().catch(() => '')).slice(0, 200));
        const url = (await rs.json()).uploadUrl;
        const STUK = 327680 * 9;   // veelvoud van 320 KiB
        for (let off = 0; off < buf.length; off += STUK) {
          const deel = buf.subarray(off, Math.min(buf.length, off + STUK));
          const rp = await fetch(url, { method: 'PUT', headers: { 'Content-Type': 'application/octet-stream', 'Content-Length': String(deel.length),
            'Content-Range': `bytes ${off}-${off + deel.length - 1}/${buf.length}` }, body: deel });
          if (!rp.ok) throw new Error('upload HTTP ' + rp.status);
        }
      }
      res.attached++;
    } catch (e) { res.attach_error = String(e.message || e).slice(0, 240); }
  }
  return res;
}

// v15.305.0 (Johan 16-10): PROFIEL-bijlagen (verbruiksprofiel, bv. Fluvius-kwartierexport) uit dezelfde mail als de factuur:
//   csv/txt/tsv/xls/xlsx/xlsm/zip, geen inline-bijlagen, max. 12 MB per bestand. → [{ base64, fileName, size }]
async function getProfielAttachments(msgId) {
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  // v15.310.0: lijst ZONDER contentBytes ($select op de basis-velden) → geen reuzen-respons bij grote bijlagen; inhoud per bestand via $value.
  const r = await _g(`/users/${mb}/messages/${encodeURIComponent(msgId)}/attachments?$select=id,name,size,isInline,contentType`);
  if (!r.ok) throw new Error('Graph attachments: HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  const j = await r.json();
  // v15.310.0 (Johan 16-10): grote bijlagen (bv. een Fluvius-kwartierexport van ± 10 MB) komen in de lijst ZONDER contentBytes →
  //   werden stil overgeslagen (profiel uit de factuurmail kwam niet aan). Nu: ontbreekt contentBytes → apart ophalen via
  //   /attachments/{id}/$value. Limiet 20 MB per bestand.
  const kand = (j.value || [])
    .filter(a => (!a['@odata.type'] || String(a['@odata.type']).indexOf('fileAttachment') >= 0) && !a.isInline)
    .filter(a => /\.(csv|txt|tsv|xls|xlsx|xlsm|zip)$/i.test(String(a.name || '')))
    .filter(a => !(+a.size > 20 * 1024 * 1024));
  const uit = [];
  for (const a of kand) {
    let b64 = a.contentBytes || null;
    if (!b64 && a.id) {
      try {
        const rv = await _g(`/users/${mb}/messages/${encodeURIComponent(msgId)}/attachments/${encodeURIComponent(a.id)}/$value`, { headers: { 'Content-Type': 'application/octet-stream' } });
        if (rv.ok) b64 = Buffer.from(await rv.arrayBuffer()).toString('base64');
        else console.warn('[graph] bijlage $value HTTP ' + rv.status + ' voor ' + a.name);
      } catch (e) { console.warn('[graph] bijlage $value faalde voor ' + a.name + ': ' + e.message); }
    }
    if (b64) uit.push({ base64: b64, fileName: a.name, size: +a.size || null });
  }
  return uit;
}

// v15.360.0 (Johan 29-10): ANTWOORD-CONCEPT op een bestaande mail (allen beantwoorden), in dezelfde thread. Zoekt de recentste mail
//   van «van» (sinds «sinds», onderwerp bevat «onderwerp»), maakt een createReplyAll-concept en zet «html» bovenaan (boven het citaat).
//   Er wordt NIETS verstuurd.
async function createReplyDraft(mailbox, zoek, html, opts) {
  const prof = (opts && opts.profiel) === 'fluctus' ? 'fluctus' : undefined;
  const mb = encodeURIComponent(String(mailbox || _env('GRAPH_MAILBOX')));
  const van = String((zoek && zoek.van) || '').toLowerCase().replace(/'/g, '');
  const sinds = String((zoek && zoek.sinds) || '').replace(/[^0-9TZ:.-]/g, '') || new Date(Date.now() - 14 * 864e5).toISOString();
  const filt = `receivedDateTime ge ${sinds} and from/emailAddress/address eq '${van}'`;
  const r = await _g(`/users/${mb}/messages?$filter=${encodeURIComponent(filt)}&$top=50&$select=id,subject,receivedDateTime,from`, {}, prof);   // geen $orderby samen met $filter (InefficientFilter) → sorteren in code
  if (!r.ok) throw new Error('Graph zoeken: HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  const ond = String((zoek && zoek.onderwerp) || '').toLowerCase();
  const m = ((await r.json()).value || []).sort((x, y) => String(y.receivedDateTime).localeCompare(String(x.receivedDateTime))).find(x => !ond || String(x.subject || '').toLowerCase().indexOf(ond) >= 0);
  if (!m) throw new Error('geen mail gevonden van ' + van + (ond ? ' met «' + ond + '»' : ''));
  const rc = await _g(`/users/${mb}/messages/${encodeURIComponent(m.id)}/createReplyAll`, { method: 'POST', body: '{}' }, prof);
  if (!rc.ok) throw new Error('Graph createReplyAll: HTTP ' + rc.status + ' ' + (await rc.text().catch(() => '')).slice(0, 200));
  const d = await rc.json();
  const oud = (d.body && d.body.content) || '';
  const nieuw = /<body[^>]*>/i.test(oud) ? oud.replace(/<body([^>]*)>/i, (x) => x + String(html || '')) : (String(html || '') + oud);
  const rp = await _g(`/users/${mb}/messages/${encodeURIComponent(d.id)}`, { method: 'PATCH', body: JSON.stringify({ body: { contentType: 'HTML', content: nieuw } }) }, prof);
  if (!rp.ok) throw new Error('Graph concept bijwerken: HTTP ' + rp.status + ' ' + (await rp.text().catch(() => '')).slice(0, 200));
  const u = await rp.json();
  return { id: u.id, webLink: u.webLink || null, onderwerp: u.subject || null, antwoord_op: { onderwerp: m.subject, ontvangen: m.receivedDateTime },
    aan: (u.toRecipients || []).map(x => x.emailAddress && x.emailAddress.address), cc: (u.ccRecipients || []).map(x => x.emailAddress && x.emailAddress.address) };
}

// v15.398.0 (Johan 04-11): FACTUUR-HERSTEL — zoeken in de dossier-mailbox (alle mappen) en bijlagen oplijsten, enkel lezen.
async function zoekBerichten(term, top) {
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  const t = String(term || '').replace(/["\\]/g, ' ').trim(); if (t.length < 3) return [];
  const q = `/users/${mb}/messages?$search=${encodeURIComponent('"' + t + '"')}&$select=id,subject,from,toRecipients,receivedDateTime,hasAttachments,conversationId,parentFolderId&$top=${Math.min(50, top || 25)}`;
  const r = await _g(q);
  if (!r.ok) throw new Error('Graph zoek: HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  const j = await r.json();
  let _ax = null; try { _ax = await archiefMapId(false); } catch (e) {}   // v15.407.0: archiefkopieën nooit als factuur-kandidaat
  return (j.value || []).filter(m => !_ax || m.parentFolderId !== _ax).map(m => ({ id: m.id, subject: m.subject || '', from: (m.from && m.from.emailAddress && m.from.emailAddress.address) || '',
    aan: (m.toRecipients || []).map(x => x && x.emailAddress && x.emailAddress.address).filter(Boolean), ontvangen: m.receivedDateTime || '', bijlage: !!m.hasAttachments, conv: m.conversationId || '' }));
}
async function conversatieBerichten(convId) {
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  const c = String(convId || '').replace(/'/g, "''"); if (!c) return [];
  const r = await _g(`/users/${mb}/messages?$filter=${encodeURIComponent("conversationId eq '" + c + "'")}&$select=id,subject,from,receivedDateTime,hasAttachments,conversationId,parentFolderId&$top=50`);
  if (!r.ok) throw new Error('Graph conversatie: HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  const j = await r.json();
  let _ax = null; try { _ax = await archiefMapId(false); } catch (e) {}
  return (j.value || []).filter(m => !_ax || m.parentFolderId !== _ax).map(m => ({ id: m.id, subject: m.subject || '', from: (m.from && m.from.emailAddress && m.from.emailAddress.address) || '', ontvangen: m.receivedDateTime || '', bijlage: !!m.hasAttachments, conv: m.conversationId || '' }));
}
// 15.521.0 (Johan 03-12): ALLE bijlagen van een mail (projectmail → gesprek): niet-inline fileAttachments ≤ 20 MB, max 10, met inhoud (base64).
async function alleBijlagen(msgId) {
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  const r = await _g(`/users/${mb}/messages/${encodeURIComponent(msgId)}/attachments?$select=id,name,size,isInline,contentType`);
  if (!r.ok) throw new Error('Graph attachments: HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  const j = await r.json();
  const kand = (j.value || []).filter(a => (!a['@odata.type'] || String(a['@odata.type']).indexOf('fileAttachment') >= 0) && !a.isInline && !(+a.size > 20 * 1024 * 1024)).slice(0, 10);
  const uit = [];
  for (const a of kand) {
    let b64 = a.contentBytes || null;
    if (!b64 && a.id) {
      try { const rv = await _g(`/users/${mb}/messages/${encodeURIComponent(msgId)}/attachments/${encodeURIComponent(a.id)}/$value`, { headers: { 'Content-Type': 'application/octet-stream' } });
        if (rv.ok) b64 = Buffer.from(await rv.arrayBuffer()).toString('base64'); else console.warn('[graph] bijlage $value HTTP ' + rv.status + ' voor ' + a.name); }
      catch (e) { console.warn('[graph] bijlage $value faalde voor ' + a.name + ': ' + e.message); }
    }
    if (b64) uit.push({ base64: b64, fileName: a.name || 'bijlage', contentType: String(a.contentType || 'application/octet-stream').toLowerCase(), size: +a.size || null });
  }
  return uit;
}
async function bijlagenInfo(msgId) {
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  const r = await _g(`/users/${mb}/messages/${encodeURIComponent(msgId)}/attachments?$select=id,name,contentType,size,isInline`);
  if (!r.ok) throw new Error('Graph bijlagen: HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  const j = await r.json();
  return (j.value || []).filter(a => !a.isInline).map(a => ({ naam: a.name || '', type: a.contentType || '', kb: Math.round((+a.size || 0) / 1024) }));
}

// v15.407.0 (Johan 06-11): ARCHIEFKOPIE van een platformmail (Brevo) in de map «Verzonden dossiers» van de dossier-mailbox
//   (GRAPH_MAILBOX = dossier@). Brevo-mails komen in geen enkele Verzonden items; dit is het spoor in Outlook.
//   - Map op het hoogste niveau (NIET onder Inbox) → de inbound-poller (enkel Inbox) ziet ze nooit.
//   - Aangemaakt als VERZONDEN bericht (PR_MESSAGE_FLAGS 0x0E07 = 1, gelezen) → geen concept, kan niet per ongeluk vertrekken.
//   - Bijlagen: zoveel mogelijk in de aanmaak-call (samen < 2,8 MB base64), de rest erna (POST of upload-sessie).
//   - Factuur-herstel (zoekBerichten/conversatieBerichten) slaat deze map over.
const ARCHIEF_MAP = 'Verzonden dossiers';
let _archiefId = null;
async function archiefMapId(maak) {
  if (_archiefId) return _archiefId;
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  const r = await _g(`/users/${mb}/mailFolders?$filter=${encodeURIComponent("displayName eq '" + ARCHIEF_MAP + "'")}&$select=id,displayName`);
  if (r.ok) { const f = ((await r.json()).value || [])[0]; if (f) { _archiefId = f.id; return f.id; } }
  if (!maak) return null;
  const c = await _g(`/users/${mb}/mailFolders`, { method: 'POST', body: JSON.stringify({ displayName: ARCHIEF_MAP }) });
  if (!c.ok) throw new Error('Graph archiefmap: HTTP ' + c.status + ' ' + (await c.text().catch(() => '')).slice(0, 200));
  _archiefId = (await c.json()).id; return _archiefId;
}
async function archiveerVerzonden(o) {
  o = o || {};
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  const fid = await archiefMapId(true);
  const adr = (x) => ({ emailAddress: { address: String((x && x.mail) || x || ''), ...(x && x.naam ? { name: String(x.naam) } : {}) } });
  const nu = new Date().toISOString();
  const att = (Array.isArray(o.bijlagen) ? o.bijlagen : []).filter(a => a && a.contentBytes).slice().sort((a, b) => String(a.contentBytes).length - String(b.contentBytes).length);
  const mee = [], later = []; let som = 0;
  for (const a of att) { const n = String(a.contentBytes).length; if (som + n < 2.8 * 1024 * 1024) { mee.push(a); som += n; } else later.push(a); }
  const fa = (a) => ({ '@odata.type': '#microsoft.graph.fileAttachment', name: String(a.name || 'bijlage.pdf'), contentType: String(a.contentType || 'application/pdf'), contentBytes: String(a.contentBytes) });
  const msg = {
    subject: String(o.onderwerp || ''), body: { contentType: 'HTML', content: String(o.html || '') },
    from: adr(o.van), sender: adr(o.van),
    toRecipients: (o.aan || []).filter(Boolean).map(adr), ccRecipients: (o.cc || []).filter(Boolean).map(adr), bccRecipients: (o.bcc || []).filter(Boolean).map(adr),
    isRead: true,
    singleValueExtendedProperties: [{ id: 'Integer 0x0E07', value: '1' }, { id: 'SystemTime 0x0039', value: nu }, { id: 'SystemTime 0x0E06', value: nu }],
    attachments: mee.map(fa)
  };
  const r = await _g(`/users/${mb}/mailFolders/${encodeURIComponent(fid)}/messages`, { method: 'POST', body: JSON.stringify(msg) });
  if (!r.ok) throw new Error('Graph archief: HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  const m = await r.json();
  const res = { id: m.id, map: ARCHIEF_MAP, mailbox: decodeURIComponent(mb), bijlagen: mee.length, ontbreekt: [], fout: null };
  for (const a of later) {
    try {
      const buf = Buffer.from(String(a.contentBytes), 'base64');
      if (buf.length < 2.9 * 1024 * 1024) {
        const ra = await _g(`/users/${mb}/messages/${encodeURIComponent(m.id)}/attachments`, { method: 'POST', body: JSON.stringify(fa(a)) });
        if (!ra.ok) throw new Error('HTTP ' + ra.status + ' ' + (await ra.text().catch(() => '')).slice(0, 200));
      } else {
        const rs = await _g(`/users/${mb}/messages/${encodeURIComponent(m.id)}/attachments/createUploadSession`, { method: 'POST',
          body: JSON.stringify({ AttachmentItem: { attachmentType: 'file', name: String(a.name || 'bijlage.pdf'), size: buf.length, contentType: String(a.contentType || 'application/pdf') } }) });
        if (!rs.ok) throw new Error('uploadSession HTTP ' + rs.status + ' ' + (await rs.text().catch(() => '')).slice(0, 200));
        const url = (await rs.json()).uploadUrl, STUK = 327680 * 9;
        for (let off = 0; off < buf.length; off += STUK) {
          const deel = buf.subarray(off, Math.min(buf.length, off + STUK));
          const rp = await fetch(url, { method: 'PUT', headers: { 'Content-Type': 'application/octet-stream', 'Content-Length': String(deel.length), 'Content-Range': `bytes ${off}-${off + deel.length - 1}/${buf.length}` }, body: deel });
          if (!rp.ok) throw new Error('upload HTTP ' + rp.status);
        }
      }
      res.bijlagen++;
    } catch (e) { res.ontbreekt.push(String(a.name || '')); res.fout = String(e.message || e).slice(0, 240); }
  }
  return res;
}
// 15.551.0 (Johan 11-12): REMINDER = de recentste mail van een draad (alle mappen, ook Verzonden) opnieuw doorsturen MET de volledige ketting.
//   zoek: tekst die in het onderwerp moet staan (bv. «EME-NOB FLX-…»). Graph /forward zet de vorige mails als citaat onder het commentaar.
async function forwardLaatste(zoek, aan, cc, commentHtml) {
  const mb = encodeURIComponent(_env('GRAPH_MAILBOX'));
  const t = String(zoek || '').replace(/["\\]/g, ' ').trim(); if (t.length < 5) throw new Error('zoekterm te kort');
  const r = await _g(`/users/${mb}/messages?$search=${encodeURIComponent('"' + t + '"')}&$select=id,subject,receivedDateTime,sentDateTime,parentFolderId,from&$top=50`);
  if (!r.ok) throw new Error('Graph zoek: HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  let _ax = null; try { _ax = await archiefMapId(false); } catch (e) {}
  const lijst = ((await r.json()).value || []).filter(m => (!_ax || m.parentFolderId !== _ax) && String(m.subject || '').toLowerCase().indexOf(t.toLowerCase()) >= 0)
    .sort((x, y) => String(y.receivedDateTime || y.sentDateTime || '').localeCompare(String(x.receivedDateTime || x.sentDateTime || '')));
  const m = lijst[0]; if (!m) throw new Error('geen eerdere mail gevonden met «' + t + '» in het onderwerp');
  const rec = (a) => (Array.isArray(a) ? a : [a]).filter(Boolean).map(x => ({ emailAddress: { address: String(x).trim() } }));
  const rf = await _g(`/users/${mb}/messages/${encodeURIComponent(m.id)}/forward`, { method: 'POST', body: JSON.stringify({ comment: String(commentHtml || ''), toRecipients: rec(aan), ccRecipients: rec(cc) }) });
  if (!rf.ok) throw new Error('Graph forward: HTTP ' + rf.status + ' ' + (await rf.text().catch(() => '')).slice(0, 200));
  return { onderwerp: m.subject || '', van: (m.from && m.from.emailAddress && m.from.emailAddress.address) || '', datum: m.receivedDateTime || m.sentDateTime || null, ketting: lijst.length };
}
// v15.579.0 (Johan 15-12): ECS-POWER via Graph — mailbox ECS_GRAPH_MAILBOX (dossiers@ecs-power.be), profiel 'ecs'.
//   Rechten via Exchange Online RBAC for Applications (scope: dossiers@ en johan.konings@ecs-power.be).
const ecsHdt = require('./ecs-handtekening');
function ecsGraphEnabled() { const c = _creds('ecs'); return !!(c.tenant && c.clientId && c.secret && _env('ECS_GRAPH_MAILBOX')); }
function ecsMailbox() { return String(_env('ECS_GRAPH_MAILBOX') || '').trim(); }
async function ecsLeesTest(mailbox) {
  const mb = encodeURIComponent(String(mailbox || ecsMailbox()));
  const r = await _g(`/users/${mb}/mailFolders/inbox/messages?$top=1&$select=id,subject,receivedDateTime`, { method: 'GET' }, 'ecs');
  const t = await r.text().catch(() => '');
  let j = null; try { j = JSON.parse(t); } catch (e) {}
  if (!r.ok) return { ok: false, status: r.status, fout: ((j && j.error && (j.error.code + ': ' + j.error.message)) || t).slice(0, 300) };
  const m = (j && j.value && j.value[0]) || null;
  return { ok: true, status: r.status, laatste: m ? { onderwerp: m.subject || '', ontvangen: m.receivedDateTime || null } : null };
}
// 15.585.0 (Johan 15-12): mails LEZEN in een ECS-mailbox (enkel binnen de RBAC-scope: dossiers@ en johan.konings@) — lijst + één bericht
async function ecsMailLijst(mailbox, opts) {
  opts = opts || {}; const mb = encodeURIComponent(String(mailbox || ecsMailbox()));
  const q = ['$top=' + Math.min(50, Math.max(1, +opts.top || 25)), '$orderby=receivedDateTime desc', '$select=id,subject,from,receivedDateTime,bodyPreview,hasAttachments'];
  const f = []; if (opts.van) f.push(`from/emailAddress/address eq '${String(opts.van).replace(/'/g, "''")}'`); if (opts.sinds) f.push(`receivedDateTime ge ${new Date(opts.sinds).toISOString()}`);
  if (f.length) { q.splice(1, 1); q.push('$filter=' + encodeURIComponent(f.join(' and '))); }   // $filter + $orderby = InefficientFilter → sorteren in code
  const r = await _g(`/users/${mb}/messages?` + q.join('&'), { method: 'GET' }, 'ecs'); const t = await r.text().catch(() => ''); let j = null; try { j = JSON.parse(t); } catch (e) {}
  if (!r.ok) throw new Error('Graph ECS lijst: HTTP ' + r.status + ' ' + ((j && j.error && (j.error.code + ': ' + j.error.message)) || t).slice(0, 300));
  return (j.value || []).sort((a, b) => String(b.receivedDateTime || '').localeCompare(String(a.receivedDateTime || ''))).map(m => ({ id: m.id, onderwerp: m.subject || '', van: (m.from && m.from.emailAddress && m.from.emailAddress.address) || '', van_naam: (m.from && m.from.emailAddress && m.from.emailAddress.name) || '', ontvangen: m.receivedDateTime, voorproef: m.bodyPreview || '', bijlagen: !!m.hasAttachments }));
}
async function ecsMailLees(mailbox, id) {
  const mb = encodeURIComponent(String(mailbox || ecsMailbox()));
  const r = await _g(`/users/${mb}/messages/${encodeURIComponent(id)}?$select=id,subject,from,toRecipients,ccRecipients,receivedDateTime,body,hasAttachments`, { method: 'GET', headers: { Prefer: 'outlook.body-content-type="text"' } }, 'ecs');
  const t = await r.text().catch(() => ''); let j = null; try { j = JSON.parse(t); } catch (e) {}
  if (!r.ok) throw new Error('Graph ECS lees: HTTP ' + r.status + ' ' + ((j && j.error && (j.error.code + ': ' + j.error.message)) || t).slice(0, 300));
  const adr = L => (L || []).map(x => x && x.emailAddress && x.emailAddress.address).filter(Boolean);
  return { id: j.id, onderwerp: j.subject || '', van: (j.from && j.from.emailAddress && j.from.emailAddress.address) || '', aan: adr(j.toRecipients), cc: adr(j.ccRecipients), ontvangen: j.receivedDateTime, tekst: String((j.body && j.body.content) || '').slice(0, 30000), bijlagen: !!j.hasAttachments };
}
// 15.587.0 (Johan 16-12): bijlagen van een mail in een ECS-mailbox (lijst + één bijlage als base64) — enkel lezen
async function ecsBijlagenLijst(mailbox, id) {
  const mb = encodeURIComponent(String(mailbox || ecsMailbox()));
  const r = await _g(`/users/${mb}/messages/${encodeURIComponent(id)}/attachments?$select=id,name,contentType,size,isInline`, { method: 'GET' }, 'ecs');
  const t = await r.text().catch(() => ''); let j = null; try { j = JSON.parse(t); } catch (e) {}
  if (!r.ok) throw new Error('Graph ECS bijlagen: HTTP ' + r.status + ' ' + ((j && j.error && (j.error.code + ': ' + j.error.message)) || t).slice(0, 300));
  return (j.value || []).map(a => ({ id: a.id, naam: a.name || '', type: a.contentType || '', grootte: a.size || 0, inline: !!a.isInline }));
}
async function ecsBijlage(mailbox, id, bid) {
  const mb = encodeURIComponent(String(mailbox || ecsMailbox()));
  const r = await _g(`/users/${mb}/messages/${encodeURIComponent(id)}/attachments/${encodeURIComponent(bid)}`, { method: 'GET' }, 'ecs');
  const t = await r.text().catch(() => ''); let j = null; try { j = JSON.parse(t); } catch (e) {}
  if (!r.ok) throw new Error('Graph ECS bijlage: HTTP ' + r.status + ' ' + ((j && j.error && (j.error.code + ': ' + j.error.message)) || t).slice(0, 300));
  return { naam: j.name || '', type: j.contentType || '', grootte: j.size || 0, b64: j.contentBytes || '' };
}
// 15.600.0 (Johan 17-12): ook de eigen dossier-mailbox (GRAPH_MAILBOX) kan grote bijlagen sturen (concept → bijlagen/upload-sessie → versturen;
//   het bericht komt in Verzonden items van die mailbox). Zelfde logica als ECS, ander Graph-profiel.
async function _stuurMetBijlagen(mb, mbAdr, message, bijl, profiel) {
  const fout = async (r, wat) => { const t = await r.text().catch(() => ''); let d = t; try { const j = JSON.parse(t); d = j.error ? (j.error.code + ': ' + j.error.message) : t; } catch (e) {} return new Error('Graph '+(profiel==='ecs'?'ECS ':'')+' ' + wat + ': HTTP ' + r.status + ' ' + String(d).slice(0, 300)); };
  const r1 = await _g(`/users/${mb}/messages`, { method: 'POST', body: JSON.stringify(message) }, profiel); if (!r1.ok) throw await fout(r1, 'concept');
  const id = (await r1.json()).id, idE = encodeURIComponent(id);
  try {
    for (const a of bijl) {
      const buf = Buffer.from(a.contentBytes, 'base64');
      if (buf.length < 2.8 * 1024 * 1024) { const ra = await _g(`/users/${mb}/messages/${idE}/attachments`, { method: 'POST', body: JSON.stringify(a) }, profiel); if (!ra.ok) throw await fout(ra, 'bijlage ' + a.name); continue; }
      const rs = await _g(`/users/${mb}/messages/${idE}/attachments/createUploadSession`, { method: 'POST', body: JSON.stringify({ AttachmentItem: { attachmentType: 'file', name: a.name, size: buf.length, contentType: a.contentType } }) }, profiel);
      if (!rs.ok) throw await fout(rs, 'upload-sessie ' + a.name);
      const url = (await rs.json()).uploadUrl, STUK = 320 * 1024 * 10;   // 3,2 MB, veelvoud van 320 KiB
      for (let o = 0; o < buf.length; o += STUK) { const deel = buf.subarray(o, Math.min(buf.length, o + STUK));
        const rp = await fetch(url, { method: 'PUT', headers: { 'Content-Length': String(deel.length), 'Content-Range': `bytes ${o}-${o + deel.length - 1}/${buf.length}`, 'Content-Type': 'application/octet-stream' }, body: deel });
        if (!rp.ok && rp.status !== 200 && rp.status !== 201 && rp.status !== 202) throw await fout(rp, 'upload ' + a.name); }
    }
    const rz = await _g(`/users/${mb}/messages/${idE}/send`, { method: 'POST' }, profiel); if (!rz.ok) throw await fout(rz, 'versturen');
  } catch (e) { try { await _g(`/users/${mb}/messages/${idE}`, { method: 'DELETE' }, profiel); } catch (e2) {} throw e; }
  return { ok: true, van: mbAdr, bijlagen: bijl.length };
}
async function _ecsStuurMetBijlagen(mb, mbAdr, message, bijl) { return _stuurMetBijlagen(mb, mbAdr, message, bijl, 'ecs'); }
async function ecsSendMail(to, subject, htmlContent, opts) {
  const mbAdr = (opts && opts.vanMailbox) || ecsMailbox(); if (!mbAdr) throw new Error('ECS_GRAPH_MAILBOX ontbreekt');
  const mb = encodeURIComponent(mbAdr);
  subject = _geenEuroSymbool(subject); htmlContent = _geenEuroSymbool(htmlContent);
  const rec = a => (Array.isArray(a) ? a : (a ? [a] : [])).filter(Boolean).map(x => ({ emailAddress: { address: String(x) } }));
  const lijst = rec(to); if (!lijst.length) throw new Error('ecsSendMail: geen geldige ontvanger');
  // 15.580.0 (Johan 15-12): standaard de ECS-handtekening (logo inline via cid, geen externe URL). opts.handtekening:false = zonder.
  //   opts.taal 'nl'|'fr'|'en' (taal van het dossier). Altijd «Team ECS-POWER» — geen naam of gsm (dossiers@ = het team).
  const metHdt = !(opts && opts.handtekening === false);
  let body = String(htmlContent || '');
  if (metHdt) {
    const hdt = ecsHdt.ecsHandtekeningHtml({ taal: opts && opts.taal, mailbox: mbAdr });
    body = /<\/body>/i.test(body) ? body.replace(/<\/body>/i, hdt + '</body>') : body + hdt;
  }
  const ascii = _htmlNaarAscii(body);
  const html = /^\s*<(!doctype|html)[\s>]/i.test(ascii) ? ascii : `<!DOCTYPE html><html><head><meta charset="utf-8"></head><body>${ascii}</body></html>`;
  const message = { subject: String(subject || ''), body: { contentType: 'HTML', content: html }, toRecipients: lijst };
  if (opts && opts.cc) message.ccRecipients = rec(opts.cc);
  if (opts && opts.bcc) message.bccRecipients = rec(opts.bcc);
  const bijl = [];
  if (metHdt) bijl.push(ecsHdt.ecsHandtekeningBijlage());
  const extra = (opts && Array.isArray(opts.bijlagen)) ? opts.bijlagen.filter(a => a && a.contentBytes).map(a => ({ '@odata.type': '#microsoft.graph.fileAttachment', name: String(a.name || 'bijlage.pdf'), contentType: String(a.contentType || 'application/pdf'), contentBytes: String(a.contentBytes) })) : [];
  // 15.586.0 (Johan 15-12): bijlagen (rapporten) → concept + bijlagen + versturen (sendMail in één keer gaat maar tot ± 3 MB; grote bestanden via een upload-sessie)
  if (extra.length) return _ecsStuurMetBijlagen(mb, mbAdr, message, bijl.concat(extra));
  if (bijl.length) message.attachments = bijl;
  const r = await _g(`/users/${mb}/sendMail`, { method: 'POST', body: JSON.stringify({ message, saveToSentItems: true }) }, 'ecs');
  if (!r.ok) { const t = await r.text().catch(() => ''); let d = t; try { const j = JSON.parse(t); d = j.error ? (j.error.code + ': ' + j.error.message) : t; } catch (e) {} throw new Error('Graph ECS sendMail: HTTP ' + r.status + ' ' + String(d).slice(0, 300)); }
  return { ok: true, van: mbAdr };
}
// 15.600.0 (Johan 17-12): mail vanuit de eigen dossier-mailbox (GRAPH_MAILBOX, bv. dossier@energie-compas.eu) met bijlagen van elke grootte,
//   opgeslagen in Verzonden items. opts: { cc, bcc, bijlagen:[{name,contentType,contentBytes}], from_naam }.
async function sendMailDossier(to, subject, htmlContent, opts) {
  const mbAdr = _env('GRAPH_MAILBOX'); if (!mbAdr) throw new Error('GRAPH_MAILBOX ontbreekt'); const mb = encodeURIComponent(mbAdr);
  subject = _geenEuroSymbool(subject); htmlContent = _geenEuroSymbool(htmlContent);
  const rec = a => (Array.isArray(a) ? a : (a ? [a] : [])).filter(Boolean).map(x => ({ emailAddress: { address: String(x) } }));
  const lijst = rec(to); if (!lijst.length) throw new Error('sendMailDossier: geen geldige ontvanger');
  const ascii = _htmlNaarAscii(String(htmlContent || ''));
  const html = /^\s*<(!doctype|html)[\s>]/i.test(ascii) ? ascii : `<!DOCTYPE html><html><head><meta charset="utf-8"></head><body>${ascii}</body></html>`;
  const message = { subject: String(subject || ''), body: { contentType: 'HTML', content: html }, toRecipients: lijst };
  if (opts && opts.cc) message.ccRecipients = rec(opts.cc);
  if (opts && opts.bcc) message.bccRecipients = rec(opts.bcc);
  if (opts && opts.from_naam) message.from = { emailAddress: { address: mbAdr, name: String(opts.from_naam) } };
  const bijl = (opts && Array.isArray(opts.bijlagen)) ? opts.bijlagen.filter(a => a && a.contentBytes).map(a => ({ '@odata.type': '#microsoft.graph.fileAttachment', name: String(a.name || 'bijlage.pdf'), contentType: String(a.contentType || 'application/pdf'), contentBytes: String(a.contentBytes) })) : [];
  if (bijl.length) return _stuurMetBijlagen(mb, mbAdr, message, bijl, undefined);
  const r = await _g(`/users/${mb}/sendMail`, { method: 'POST', body: JSON.stringify({ message, saveToSentItems: true }) });
  if (!r.ok && r.status !== 202) throw new Error('Graph sendMail: HTTP ' + r.status + ' ' + (await r.text().catch(() => '')).slice(0, 200));
  return { ok: true, van: mbAdr, bijlagen: 0 };
}
function dossierMailbox() { return String(_env('GRAPH_MAILBOX') || '').trim(); }
// 15.611.0 (Johan 19-12): ANTWOORDEN VANUIT EEN ECS-MAILBOX (bv. johan.konings@ecs-power.be) in dezelfde draad — createReplyAll,
//   «html» bovenaan (boven het citaat). Enkel interne ontvangers (@ecs-power.be), anders wordt het concept verwijderd en geweigerd.
//   opts.verstuur:true = meteen versturen; anders blijft het een concept in die mailbox.
async function ecsAntwoord(mailbox, messageId, html, opts) {
  const mb = encodeURIComponent(String(mailbox || ''));
  const rc = await _g(`/users/${mb}/messages/${encodeURIComponent(messageId)}/createReplyAll`, { method: 'POST', body: '{}' }, 'ecs');
  if (!rc.ok) throw new Error('Graph createReplyAll: HTTP ' + rc.status + ' ' + (await rc.text().catch(() => '')).slice(0, 200));
  const d = await rc.json();
  const adr = x => (x || []).map(r => String((r.emailAddress && r.emailAddress.address) || '').toLowerCase()).filter(Boolean);
  const aan = adr(d.toRecipients), cc = adr(d.ccRecipients), eigen = String(mailbox || '').toLowerCase();
  const extern = aan.concat(cc).filter(a => !/@ecs-power\.be$/.test(a));
  if (extern.length) { await _g(`/users/${mb}/messages/${encodeURIComponent(d.id)}`, { method: 'DELETE' }, 'ecs').catch(() => {}); throw new Error('externe ontvanger(s): ' + extern.join(', ')); }
  const oud = (d.body && d.body.content) || '', blok = _htmlNaarAscii(_geenEuroSymbool(String(html || '')));
  const nieuw = /<body[^>]*>/i.test(oud) ? oud.replace(/<body([^>]*)>/i, (x) => x + blok) : (blok + oud);
  const rp = await _g(`/users/${mb}/messages/${encodeURIComponent(d.id)}`, { method: 'PATCH', body: JSON.stringify({ body: { contentType: 'HTML', content: nieuw } }) }, 'ecs');
  if (!rp.ok) throw new Error('Graph concept bijwerken: HTTP ' + rp.status + ' ' + (await rp.text().catch(() => '')).slice(0, 200));
  const u = await rp.json();
  let verstuurd = false;
  if (opts && opts.verstuur) {
    const rs = await _g(`/users/${mb}/messages/${encodeURIComponent(d.id)}/send`, { method: 'POST' }, 'ecs');
    if (!rs.ok) throw new Error('Graph versturen: HTTP ' + rs.status + ' ' + (await rs.text().catch(() => '')).slice(0, 200));
    verstuurd = true;
  }
  return { id: d.id, verstuurd, onderwerp: u.subject || d.subject || null, aan, cc: cc.filter(a => a !== eigen), van: eigen };
}

module.exports = { ecsAntwoord, sendMailDossier, dossierMailbox, forwardLaatste, alleBijlagen, zoekBerichten, conversatieBerichten, bijlagenInfo, graphEnabled, getToken, fetchUnread, fetchRecent, getPdfAttachments, getProfielAttachments, getBody, markRead, moveToFolder, ensureFolder, moveToVerwerkt, mapBerichten, naarInbox, sendMail, createDraft, createReplyDraft, fluctusGraphEnabled, archiveerVerzonden, archiefMapId, ecsGraphEnabled, ecsMailbox, ecsLeesTest, ecsSendMail, ecsMailLijst, ecsMailLees, ecsBijlagenLijst, ecsBijlage };
