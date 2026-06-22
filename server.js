/**
 * tUtiköltség — valós idejű szinkronizációs szerver (v2)
 * Synology NAS-ra, Node.js (Package Center)
 *
 * TERVEZÉSI ELVEK:
 *  - A szerver tárolja a "hivatalos" állapotot, DE soha nem csap el csendben
 *    kliens-oldali offline módosításokat. Csatlakozáskor / mentéskor a szerver
 *    ÖSSZEFÉSÜLI (merge) a kliens által küldött állapotot a sajátjával,
 *    nem egyszerűen felülírja.
 *  - Listás adatok (expenses, barrels, bugReports): elem-szintű merge,
 *    minden elemnek van egy stabil _id-ja. Ami csak az egyik oldalon van,
 *    bekerül; ami mindkettőn megvan, az újabb _modifiedAt nyer.
 *  - Egyszerű listák (members, guests, activeCurrencies): unió, plusz
 *    "tombstone" (törlés-jelölő) lista, hogy egy törölt tag ne kísértsen
 *    vissza a másik kliens régebbi állapotából.
 *  - Skalár mezők (tripName, equalMode, rates): utolsó módosítás nyer
 *    (_updatedAt alapján).
 *  - Atomi fájlírás (temp + rename), hogy konkurrens írás ne korrumpálja
 *    a JSON-t félbeszakadt mentéskor.
 *
 * Telepítés:
 *   npm install ws
 *   node server.js
 *
 * Portok: HTTP 3000, WebSocket 3001
 */

const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const DATA_DIR = path.join(__dirname, 'data');
const PORT_HTTP = process.env.PORT || 3000; // Render a PORT env-változón adja meg a portot
// Az OpenAI API kulcs SOSEM kerül a kódba — kizárólag környezeti változóból
// olvassuk be. Beállítás a NAS-on: export OPENAI_API_KEY="sk-..." a szerver
// indítása előtt (pl. egy .env-szerű betöltő scriptben vagy a profil fájlban).
const OPENAI_API_KEY = process.env.OPENAI_API_KEY || '';

if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR);

function sanitizeId(id) {
  return String(id || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 100);
}

function projectFile(id) {
  return path.join(DATA_DIR, sanitizeId(id) + '.json');
}

// ── Atomi fájlírás ──────────────────────────────────────
function writeProjectAtomic(id, data) {
  const file = projectFile(id);
  const tmp = file + '.tmp-' + process.pid + '-' + Date.now();
  fs.writeFileSync(tmp, JSON.stringify(data, null, 2));
  fs.renameSync(tmp, file);
}

function readProject(id) {
  const file = projectFile(id);
  if (!fs.existsSync(file)) return null;
  try { return JSON.parse(fs.readFileSync(file, 'utf8')); }
  catch (e) { console.error(`[Adat] Sérült JSON: ${file}`, e.message); return null; }
}

function listProjects() {
  return fs.readdirSync(DATA_DIR)
    .filter(f => f.endsWith('.json') && !f.includes('.tmp-') && !f.startsWith('_'))
    .map(f => {
      const id = f.replace(/\.json$/, '');
      const data = readProject(id);
      if (!data) return null;
      return {
        id,
        name: data.tripName || id,
        memberCount: (data.members || []).length,
        expenseCount: (data.expenses || []).length,
        rev: data._rev || 0,
      };
    })
    .filter(Boolean);
}

// ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
// MERGE LOGIKA
// ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

// Elem-szintű lista merge: pl. expenses, barrels, bugReports.
// Minden elemnek van (vagy kap) egy _id mezőt. Ha mindkét oldalon megvan
// ugyanaz az _id, az újabb _modifiedAt nyer. Tombstone (_deleted: true)
// jelölésű elemek törlésként viselkednek, de csak akkor "győznek", ha
// újabbak a másik oldali verziónál.
// deletedIds (opcionális): explicit törölt _id-k listája (uniózva mindkét
// oldalról) — ha egy elem _id-ja szerepel itt, kiszűrjük az eredményből,
// még akkor is, ha az egyik oldal listájában még benne van (lemaradt kliens).
function mergeItemList(serverList, clientList, deletedIds) {
  serverList = serverList || [];
  clientList = clientList || [];
  const deleted = new Set(deletedIds || []);
  const byId = new Map();

  for (const item of serverList) {
    if (item._id) byId.set(item._id, item);
  }
  for (const item of clientList) {
    if (!item._id) { byId.set('_new_' + Math.random(), item); continue; }
    const existing = byId.get(item._id);
    if (!existing) {
      byId.set(item._id, item);
    } else {
      const existingTime = existing._modifiedAt || 0;
      const itemTime = item._modifiedAt || 0;
      if (itemTime > existingTime) byId.set(item._id, item);
      // egyenlőség esetén marad a szerveré (determinisztikus)
    }
  }

  return [...byId.values()].filter(item => !item._deleted && !deleted.has(item._id));
}

// Egyszerű string-lista (members, guests, activeCurrencies) unió + tombstone.
// serverDeleted / clientDeleted: az adott oldal explicit törlés-listája
// (mit távolított el szándékosan, hogy ne kerüljön vissza a unióból).
function mergeStringList(serverList, clientList, serverDeleted, clientDeleted) {
  serverList = serverList || [];
  clientList = clientList || [];
  const deleted = new Set([...(serverDeleted || []), ...(clientDeleted || [])]);
  const union = new Set([...serverList, ...clientList]);
  deleted.forEach(d => union.delete(d));
  return [...union];
}

// Teljes projekt merge: a kliens által küldött állapotot egyesíti a
// szerveren tárolt állapottal. Ha a szerveren még nincs semmi (első
// feltöltés), egyszerűen a kliens állapota lesz érvényes.
function mergeProject(serverData, clientData) {
  if (!serverData) {
    // Első feltöltés — nincs mivel összefésülni
    return {
      ...clientData,
      _rev: 1,
      _updatedAt: Date.now(),
    };
  }

  const serverTime = serverData._updatedAt || 0;
  const clientTime = clientData._clientUpdatedAt || clientData._updatedAt || 0;

  const merged = {
    ...serverData, // alapként a szerver állapota (skalár mezők innen indulnak)
    members: mergeStringList(
      serverData.members, clientData.members,
      serverData._deletedMembers, clientData._deletedMembers
    ),
    guests: mergeStringList(
      serverData.guests, clientData.guests,
      serverData._deletedGuests, clientData._deletedGuests
    ),
    activeCurrencies: mergeStringList(serverData.activeCurrencies, clientData.activeCurrencies, [], []),
    expenses: mergeItemList(
      serverData.expenses, clientData.expenses,
      [...new Set([...(serverData._deletedExpenses||[]), ...(clientData._deletedExpenses||[])])]
    ),
    barrels: mergeItemList(
      serverData.barrels, clientData.barrels,
      [...new Set([...(serverData._deletedBarrels||[]), ...(clientData._deletedBarrels||[])])]
    ),
    bugReports: mergeItemList(serverData.bugReports, clientData.bugReports),
    // Tombstone listák megőrzése (uniózva), hogy a jövőbeli merge-ök is tudjanak róluk
    _deletedMembers: [...new Set([...(serverData._deletedMembers||[]), ...(clientData._deletedMembers||[])])],
    _deletedGuests: [...new Set([...(serverData._deletedGuests||[]), ...(clientData._deletedGuests||[])])],
    _deletedBarrels: [...new Set([...(serverData._deletedBarrels||[]), ...(clientData._deletedBarrels||[])])],
    _deletedExpenses: [...new Set([...(serverData._deletedExpenses||[]), ...(clientData._deletedExpenses||[])])],
    // Skalár mezők: utolsó módosítás nyer
    tripName: clientTime > serverTime ? (clientData.tripName ?? serverData.tripName) : serverData.tripName,
    equalMode: clientTime > serverTime ? (clientData.equalMode ?? serverData.equalMode) : serverData.equalMode,
    rates: clientTime > serverTime ? (clientData.rates ?? serverData.rates) : serverData.rates,
    version: clientData.version || serverData.version,
    _rev: (serverData._rev || 0) + 1,
    _updatedAt: Date.now(),
  };

  return merged;
}

// ── HTTP szerver ──────────────────────────────────────────

// Segédfüggvény: POST body beolvasása (JSON), méretkorláttal a véletlen
// túl nagy feltöltések ellen (egy fotó base64-ben jellemzően 1-4 MB).
function readJsonBody(req, maxBytes = 8 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > maxBytes) {
        reject(new Error('A feltöltött kép túl nagy (max 8 MB).'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      try { resolve(JSON.parse(Buffer.concat(chunks).toString('utf8'))); }
      catch (e) { reject(new Error('Érvénytelen JSON a kérésben.')); }
    });
    req.on('error', reject);
  });
}

// Közös segédfüggvény: kép elküldése a GPT-4o-mini Vision API-nak egy adott
// prompttal, és a válasz JSON-ként való visszaadása. A kulcs SOSEM kerül a
// kliens felé — csak a szerver beszél az OpenAI-jal.
async function callVisionExtract(base64Image, mimeType, systemPrompt) {
  if (!OPENAI_API_KEY) {
    throw new Error('Nincs beállítva OPENAI_API_KEY a szerveren. Szólj a fejlesztőnek / SSH-n állítsd be.');
  }
  const response = await fetch('https://api.openai.com/v1/chat/completions', {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Authorization': `Bearer ${OPENAI_API_KEY}`
    },
    body: JSON.stringify({
      model: 'gpt-4o-mini',
      messages: [
        { role: 'system', content: systemPrompt },
        {
          role: 'user',
          content: [
            { type: 'image_url', image_url: { url: `data:${mimeType};base64,${base64Image}` } }
          ]
        }
      ],
      max_tokens: 2000,
      response_format: { type: 'json_object' }
    })
  });
  if (!response.ok) {
    const errText = await response.text().catch(() => '');
    throw new Error(`OpenAI API hiba (${response.status}): ${errText.slice(0, 300)}`);
  }
  const data = await response.json();
  const text = data.choices?.[0]?.message?.content || '';
  try { return JSON.parse(text); }
  catch (e) { throw new Error('Az AI válasza nem volt érvényes JSON: ' + text.slice(0, 200)); }
}

const KS_MENU_SCAN_PROMPT = `Egy étlap vagy itallap fotóját kapod. Olvasd ki belőle az összes tételt (étel/ital név + ár). Válaszolj KIZÁRÓLAG ezzel a JSON struktúrával, semmi mást ne írj köré:
{
  "restaurant": "<az étterem/kocsma neve, ha látható a képen, egyébként üres string>",
  "currency": "<HUF, EUR, vagy amit a képen látsz, alapértelmezett HUF>",
  "items": [
    { "name": "<tétel neve magyarul, ahogy a képen szerepel>", "price": <szám, csak a számjegyek>, "emoji": "<egy odaillő emoji, pl. 🍺 sörre, 🍕 pizzára, 🍷 borra>" }
  ]
}
Ha egy ár nem olvasható egyértelműen, becsüld meg a kontextusból, vagy hagyd ki azt a tételt. Ne találj ki tételeket amik nincsenek a képen.`;

const RECEIPT_SCAN_PROMPT = `Egy nyugta vagy számla fotóját kapod. Olvasd ki belőle a tételeket. Válaszolj KIZÁRÓLAG ezzel a JSON struktúrával, semmi mást ne írj köré:
{
  "restaurant": "<étterem/bolt neve vagy null, ha nem látható>",
  "address": "<pontos cím ha látható a nyugtán (utca, házszám) vagy null>",
  "date": "<dátum ÉÉÉÉ-HH-NN formátumban, vagy null>",
  "currency": "<HUF, EUR, vagy amit a nyugtán látsz, alapértelmezett HUF>",
  "serviceChargePercent": <egész szám, pl. 14, ha van szervizdíj/üzemeltetési díj a nyugtán; egyébként null>,
  "items": [
    { "name": "<tétel neve, pl. Pilsner Urquell 0,5l>", "qty": <egész szám, darabszám>, "unitPrice": <egységár száma>, "total": <összesen ár száma> }
  ]
}
Szabályok: az items KIZÁRÓLAG ételeket/italokat tartalmazzon — a szervizdíjat/üzemeltetési díjat NE vedd fel ide, azt a serviceChargePercent mezőbe írd. Ha az egységár nem olvasható de a total igen, számítsd ki: unitPrice = total/qty. Ne találj ki tételeket amik nincsenek a nyugtán.`;

const httpServer = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') { res.writeHead(200); res.end(); return; }

  const url = new URL(req.url, 'http://localhost');

  if (req.method === 'GET' && url.pathname === '/projects') {
    res.writeHead(200, {'Content-Type':'application/json'});
    res.end(JSON.stringify(listProjects()));
    return;
  }

  // ── AI-alapú étlap-szkennelés: fotó → strukturált JSON ──
  if (req.method === 'POST' && url.pathname === '/api/scan-menu') {
    readJsonBody(req).then(async (body) => {
      try {
        const result = await callVisionExtract(body.image, body.mimeType || 'image/jpeg', KS_MENU_SCAN_PROMPT);
        res.writeHead(200, {'Content-Type':'application/json'});
        res.end(JSON.stringify(result));
        console.log(`[AI] Étlap-szkennelés kész (${(result.items||[]).length} tétel)`);
      } catch (e) {
        console.error('[AI] Étlap-szkennelés hiba:', e.message);
        res.writeHead(500, {'Content-Type':'application/json'});
        res.end(JSON.stringify({ error: e.message }));
      }
    }).catch(e => {
      res.writeHead(400, {'Content-Type':'application/json'});
      res.end(JSON.stringify({ error: e.message }));
    });
    return;
  }

  // ── AI-alapú nyugta/számla-szkennelés: fotó → strukturált JSON ──
  if (req.method === 'POST' && url.pathname === '/api/scan-receipt') {
    readJsonBody(req).then(async (body) => {
      try {
        const result = await callVisionExtract(body.image, body.mimeType || 'image/jpeg', RECEIPT_SCAN_PROMPT);
        res.writeHead(200, {'Content-Type':'application/json'});
        res.end(JSON.stringify(result));
        console.log(`[AI] Nyugta-szkennelés kész (${(result.items||[]).length} tétel, total=${result.total})`);
      } catch (e) {
        console.error('[AI] Nyugta-szkennelés hiba:', e.message);
        res.writeHead(500, {'Content-Type':'application/json'});
        res.end(JSON.stringify({ error: e.message }));
      }
    }).catch(e => {
      res.writeHead(400, {'Content-Type':'application/json'});
      res.end(JSON.stringify({ error: e.message }));
    });
    return;
  }

  if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/index.html')) {
    const indexFile = path.join(__dirname, 'index.html');
    if (fs.existsSync(indexFile)) {
      res.writeHead(200, {'Content-Type':'text/html; charset=utf-8'});
      res.end(fs.readFileSync(indexFile));
    } else {
      res.writeHead(404); res.end('index.html not found');
    }
    return;
  }

  res.writeHead(404); res.end('Not found');
});

// ── WebSocket szerver ────────────────────────────────────
// FONTOS: { server: httpServer } — nem saját port, hanem az HTTP-szerver
// HTTP Upgrade eseményére támaszkodik. Így egyetlen portot kell kiadni
// (PORT_HTTP / 3000), és a wss:// kapcsolat is azon megy át. Render.com
// (és bármely reverse proxy) csak egy portot tesz elérhetővé külső felé.
const wss = new WebSocketServer({ server: httpServer });
const rooms = new Map(); // projectId -> Set<WebSocket>
const ksLibRooms = new Map(); // 'etlapkonyvtar' -> Set<WebSocket> (külön a projekt-szobáktól)
const activeOrders = new Map(); // projectId -> { menu, counts, payers } — csak memóriában, nem fájlban

const KS_LIB_FILE = path.join(DATA_DIR, '_etlapkonyvtar.json');
const KS_LIB_ROOM = 'etlapkonyvtar'; // fix, állandó azonosító — sosem keveredhet a projekt-szobákkal
function readKsLib() {
  if (!fs.existsSync(KS_LIB_FILE)) return [];
  try { return JSON.parse(fs.readFileSync(KS_LIB_FILE, 'utf8')); }
  catch(e) { return []; }
}
function writeKsLib(places) {
  const tmp = KS_LIB_FILE + '.tmp-' + process.pid + '-' + Date.now();
  fs.writeFileSync(tmp, JSON.stringify(places, null, 2));
  fs.renameSync(tmp, KS_LIB_FILE);
}

function broadcastToOthers(projectId, payload, exceptWs) {
  const room = rooms.get(projectId);
  if (!room) return;
  const msg = JSON.stringify(payload);
  let sent = 0;
  room.forEach(ws => {
    if (ws !== exceptWs && ws.readyState === 1) { ws.send(msg); sent++; }
  });
  if (sent) logEvent('Broadcast', exceptWs, projectId, `${sent} másik kliensnek elküldve`);
}

// ── Időbélyeges log — minden [WS] sor elé pontos időpontot tesz, hogy
//    diagnosztikánál (pl. melyik kliens mikor küldött mit) visszakereshető
//    legyen az esemény-sorrend. ──
function logWS(msg) {
  const ts = new Date().toISOString().slice(0,19).replace('T',' ');
  console.log(`[${ts}] ${msg}`);
}

// Szabványosított esemény-log — minden [WS] bejegyzés AZONOS felépítésű:
// [időbélyeg] esemény | kliens=C#@IP(név) | projekt="id" | extra részletek
// A "ws" paraméter opcionális (pl. broadcastnál a feladót külön adjuk át).
function logEvent(event, ws, projectId, details) {
  const clientPart = ws ? `${ws._clientLabel}${ws._whoAmI ? '(' + ws._whoAmI + ')' : ''}` : '–';
  const projPart = projectId ? `"${projectId}"` : '–';
  const detailPart = details ? ' | ' + details : '';
  logWS(`${event} | kliens=${clientPart} | projekt=${projPart}${detailPart}`);
}

let _clientCounter = 0;

wss.on('connection', (ws, req) => {
  ws._currentRoom = null;
  // Rövid, követhető kliens-azonosító a logokhoz: sorszám + teljes IP, hogy
  // a logban egyértelműen elkülönüljön melyik eszköz mit csinált
  // (pl. "C3@192.168.0.227"). A _whoAmI (résztvevő neve) csak akkor
  // ismert, ha a kliens már küldött legalább egy join/save üzenetet.
  _clientCounter++;
  const ip = (req?.socket?.remoteAddress || '?').replace('::ffff:', '');
  ws._clientLabel = `C${_clientCounter}@${ip}`;
  logEvent('Kapcsolódás', ws, null, null);

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); }
    catch (e) { console.error('[WS] Parse hiba:', e.message); return; }

    // ── join: csatlakozás, OPCIONÁLISAN a kliens saját (esetleg offline
    //    módosított) állapotának elküldésével együtt. Ha a kliens küld
    //    `clientData`-t, a szerver azonnal összefésüli, elmenti, és az
    //    EGYESÍTETT állapotot küldi vissza mindenkinek a szobában.
    //
    //    VÉDELEM: ha a szerveren már létezik adat ezzel az azonosítóval,
    //    és annak a tripName-je ELTÉR attól, amit a kliens vár
    //    (expectedName) — ÉS a szerveren lévő projektnek van már tartalma
    //    (legalább 1 tag vagy tétel) —, akkor ez nem összefésülés, hanem
    //    két KÜLÖNBÖZŐ projekt ütközése ugyanazon az azonosítón. Ilyenkor
    //    a szerver NEM fésül össze automatikusan, hanem elutasítja. ──
    if (msg.type === 'join' && msg.projectId) {
      const id = sanitizeId(msg.projectId);
      const serverData = readProject(id);
      if (msg.whoAmI) ws._whoAmI = msg.whoAmI; // "ki vagyok én ezen a kliensen" — logokhoz és diagnosztikához

      if (serverData && msg.expectedName) {
        const serverHasContent = (serverData.members||[]).length > 0 || (serverData.expenses||[]).length > 0;
        const nameDiffers = serverData.tripName && serverData.tripName !== msg.expectedName;
        if (serverHasContent && nameDiffers) {
          ws.send(JSON.stringify({
            type: 'rejected',
            projectId: id,
            reason: `A szerveren ezzel az azonosítóval már egy "${serverData.tripName}" nevű projekt létezik, te pedig "${msg.expectedName}"-t küldtél. Ezek nyilván két különböző projekt — kérlek ellenőrizd melyiket akartad.`
          }));
          logEvent('Join ELUTASÍTVA (névütközés)', ws, id, `szerveren="${serverData.tripName}" kliens="${msg.expectedName}"`);
          return;
        }
      }

      if (ws._currentRoom && rooms.has(ws._currentRoom)) {
        rooms.get(ws._currentRoom).delete(ws);
      }
      ws._currentRoom = id;
      if (!rooms.has(id)) rooms.set(id, new Set());
      rooms.get(id).add(ws);

      if (msg.clientData) {
        // A csatlakozó kliens hozott magával állapotot (pl. korábbi offline
        // munkamenetből) — összefésüljük a szerverével, NE veszítsünk adatot.
        const beforeExp = (serverData?.expenses||[]).length;
        const beforeDel = (serverData?._deletedExpenses||[]).join(',') || '–';
        const clientExp = (msg.clientData.expenses||[]).length;
        const clientDel = (msg.clientData._deletedExpenses||[]).join(',') || '–';

        const merged = mergeProject(serverData, msg.clientData);
        writeProjectAtomic(id, merged);

        logEvent('Join+merge', ws, id,
          `rev ${serverData?._rev ?? '–'}→${merged._rev} | expenses ${beforeExp}→${merged.expenses.length} | ` +
          `kliens hozott: ${clientExp} exp, törölt=[${clientDel}] | szerver törölt volt=[${beforeDel}] | eredmény törölt=[${(merged._deletedExpenses||[]).join(',') || '–'}]`);

        ws.send(JSON.stringify({ type: 'state', projectId: id, data: merged }));
        broadcastToOthers(id, { type: 'state', projectId: id, data: merged }, ws);
      } else {
        // Egyszerű csatlakozás, nincs mit összefésülni — visszaküldjük ami van.
        ws.send(JSON.stringify({ type: 'state', projectId: id, data: serverData }));
        logEvent('Join (egyszerű, nincs merge)', ws, id, `${rooms.get(id).size} kliens a szobában`);
      }
      return;
    }

    // ── save: kliens módosítást ment. A szerver MINDIG összefésüli
    //    a kliens állapotát a sajátjával — soha nem egyszerű felülírás.
    //    Ugyanaz a névütközés-védelem mint join-nál. ──
    if (msg.type === 'save' && msg.projectId && msg.data) {
      const id = sanitizeId(msg.projectId);
      const serverData = readProject(id);
      if (msg.whoAmI) ws._whoAmI = msg.whoAmI;

      if (serverData && msg.expectedName) {
        const serverHasContent = (serverData.members||[]).length > 0 || (serverData.expenses||[]).length > 0;
        const nameDiffers = serverData.tripName && serverData.tripName !== msg.expectedName;
        if (serverHasContent && nameDiffers) {
          ws.send(JSON.stringify({
            type: 'rejected',
            projectId: id,
            reason: `A szerveren ezzel az azonosítóval már egy "${serverData.tripName}" nevű projekt létezik, te pedig "${msg.expectedName}"-t küldtél.`
          }));
          logEvent('Save ELUTASÍTVA (névütközés)', ws, id, `szerveren="${serverData.tripName}" kliens="${msg.expectedName}"`);
          return;
        }
      }

      const beforeExp = (serverData?.expenses||[]).length;
      const beforeDel = (serverData?._deletedExpenses||[]).join(',') || '–';
      const clientExp = (msg.data.expenses||[]).length;
      const clientDel = (msg.data._deletedExpenses||[]).join(',') || '–';

      const merged = mergeProject(serverData, msg.data);
      writeProjectAtomic(id, merged);

      logEvent('Mentve (merge)', ws, id,
        `rev ${serverData?._rev ?? '–'}→${merged._rev} | expenses ${beforeExp}→${merged.expenses.length} | ` +
        `kliens hozott: ${clientExp} exp, törölt=[${clientDel}] | szerver törölt volt=[${beforeDel}] | eredmény törölt=[${(merged._deletedExpenses||[]).join(',') || '–'}]`);

      ws.send(JSON.stringify({ type: 'saved', projectId: id, data: merged }));
      broadcastToOthers(id, { type: 'state', projectId: id, data: merged }, ws);
      return;
    }

    // ── listRooms: elérhető projektek ──
    if (msg.type === 'listRooms') {
      ws.send(JSON.stringify({ type: 'roomList', rooms: listProjects() }));
      return;
    }

    // ── ksOrderUpdate: Kocsma tab aktív (még le nem zárt) rendelése —
    //    EZ NEM TARTÓS ADAT (nincs fájlba mentés), DE memóriában megőrizzük
    //    projektenként az utolsó ismert állapotot, hogy egy ÚJONNAN
    //    csatlakozó kliens (pl. aki a könyvtárból rákattint ugyanarra az
    //    étlapra, hogy bekapcsolódjon egy már futó rendelésbe) le tudja
    //    kérdezni ahelyett, hogy üres állapottal felülírná a már meglévőt. ──
    if (msg.type === 'ksOrderUpdate' && msg.projectId) {
      const id = sanitizeId(msg.projectId);
      if (msg.order) activeOrders.set(id, msg.order);
      else activeOrders.delete(id);
      broadcastToOthers(id, { type: 'ksOrderUpdate', projectId: id, order: msg.order }, ws);
      return;
    }

    // ── ksOrderQuery: "Van-e már futó aktív rendelés ennél a projektnél?"
    //    Csak a lekérdező kliensnek válaszolunk, nem broadcastoljuk. ──
    if (msg.type === 'ksOrderQuery' && msg.projectId) {
      const id = sanitizeId(msg.projectId);
      ws.send(JSON.stringify({ type: 'ksOrderUpdate', projectId: id, order: activeOrders.get(id) || null }));
      return;
    }

    // ── Étlapkönyvtár: ÁLLANDÓ, projekt-független szoba ("etlapkonyvtar"),
    //    egyszerű fájl-perzisztenciával. Nincs elem-szintű merge — ha két
    //    kliens egyszerre módosít, az utolsó mentés nyer (egy étlap-katalógusnál
    //    ez elfogadható, nem okoz adatvesztést olyan értelemben mint egy
    //    költség-tétel eltűnése). ──
    if (msg.type === 'ksLibJoin') {
      if (ws._currentKsLibRoom !== KS_LIB_ROOM) {
        if (!ksLibRooms.has(KS_LIB_ROOM)) ksLibRooms.set(KS_LIB_ROOM, new Set());
        ksLibRooms.get(KS_LIB_ROOM).add(ws);
        ws._currentKsLibRoom = KS_LIB_ROOM;
      }
      const places = readKsLib();
      ws.send(JSON.stringify({ type: 'ksLibState', places }));
      return;
    }
    if (msg.type === 'ksLibSave' && Array.isArray(msg.places)) {
      writeKsLib(msg.places);
      const room = ksLibRooms.get(KS_LIB_ROOM);
      if (room) {
        const payload = JSON.stringify({ type: 'ksLibState', places: msg.places });
        room.forEach(client => { if (client !== ws && client.readyState === 1) client.send(payload); });
      }
      logEvent('Étlapkönyvtár mentve', ws, null, `${msg.places.length} étlap`);
      return;
    }
  });

  ws.on('close', () => {
    if (ws._currentRoom && rooms.has(ws._currentRoom)) {
      rooms.get(ws._currentRoom).delete(ws);
    }
    if (ws._currentKsLibRoom && ksLibRooms.has(ws._currentKsLibRoom)) {
      ksLibRooms.get(ws._currentKsLibRoom).delete(ws);
    }
  });
});

httpServer.listen(PORT_HTTP, () => {
  console.log(`✓ HTTP + WebSocket: http://localhost:${PORT_HTTP}`);
  console.log(`  Adatok:          ${DATA_DIR}`);
  if (OPENAI_API_KEY) {
    console.log(`✓ AI szkennelés: bekapcsolva (OPENAI_API_KEY beállítva)`);
  } else {
    console.log(`⚠ AI szkennelés: KIKAPCSOLVA — nincs OPENAI_API_KEY környezeti változó beállítva`);
  }
});
