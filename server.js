const { WebSocketServer } = require('ws');
const crypto = require('crypto');

const http = require('http');
const https = require('https');
const PORT = process.env.PORT || 3000;
// Düz HTTP isteğine "ok" döner (tarayıcıdan açınca sunucunun hazır olduğunu görmek için); WebSocket aynı portta çalışır
const fs = require('fs');
const path = require('path');
// /ortak adresi: tarayıcıdan açılan web sürümü (ortak.html); diğer her adres "ok" döner
const httpServer = http.createServer((req, res) => {
  const pth = String(req.url || '').split('?')[0];
  if (pth === '/admin' || pth === '/admin/api') return adminHttp(req, res);
  if (pth === '/api/home') return apiHome(req, res);
  // Web sürümü (PWA): ana ekrana eklenince uygulama gibi açılır
  if (pth === '/manifest.webmanifest') {
    res.writeHead(200, { 'Content-Type': 'application/manifest+json; charset=utf-8', 'Cache-Control': 'no-cache' });
    return res.end(JSON.stringify({
      name: 'Tablysync', short_name: 'Tablysync', lang: 'tr',
      start_url: '/ortak', scope: '/', display: 'standalone', orientation: 'any',
      background_color: '#1e2135', theme_color: '#1e2135',
      icons: [
        { src: '/icon-192.png', sizes: '192x192', type: 'image/png', purpose: 'any' },
        { src: '/icon-512.png', sizes: '512x512', type: 'image/png', purpose: 'any' },
        { src: '/icon-512.png', sizes: '512x512', type: 'image/png', purpose: 'maskable' },
      ],
    }));
  }
  if (pth === '/sw.js') { // önce ağ, olmazsa önbellek: güncelleme yapınca herkeste hemen yenilenir
    res.writeHead(200, { 'Content-Type': 'text/javascript; charset=utf-8', 'Cache-Control': 'no-cache' });
    return res.end(`const C='bi-web-1';
self.addEventListener('install',e=>{self.skipWaiting();e.waitUntil(caches.open(C).then(c=>c.addAll(['/ortak','/icon-192.png'])).catch(()=>{}))});
self.addEventListener('activate',e=>{e.waitUntil(caches.keys().then(k=>Promise.all(k.filter(x=>x!==C).map(x=>caches.delete(x)))).then(()=>self.clients.claim()))});
self.addEventListener('fetch',e=>{const r=e.request,u=new URL(r.url);if(r.method!=='GET'||u.origin!==location.origin||!(u.pathname==='/ortak'||/^\\/icon-/.test(u.pathname)))return;
e.respondWith(fetch(r).then(x=>{const cp=x.clone();caches.open(C).then(c=>c.put(r,cp)).catch(()=>{});return x}).catch(()=>caches.match(r)))});`);
  }
  const icon = /^\/icon-(192|512)\.png$/.exec(pth);
  if (icon) {
    try {
      const body = fs.readFileSync(path.join(__dirname, 'icon-' + icon[1] + '.png'));
      res.writeHead(200, { 'Content-Type': 'image/png', 'Cache-Control': 'public, max-age=86400' });
      return res.end(body);
    } catch {}
  }
  if (String(req.url || '').split('?')[0] === '/ortak') {
    try {
      const body = fs.readFileSync(path.join(__dirname, 'ortak.html'));
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
      return res.end(body);
    } catch {}
  }
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' }); res.end('ok');
});
const wss = new WebSocketServer({ server: httpServer, maxPayload: 3 * 1024 * 1024 }); // sadece profil mesajı büyük olabilir (GIF); diğerleri aşağıda 64 KB ile sınırlı
httpServer.on('listening', () => wss.emit('listening')); // uygulama (main.js) bu olayları bekliyor
httpServer.on('error', (e) => wss.emit('error', e));
httpServer.listen(PORT);

// ---- Ortak liste (YouTube Data API v3): API anahtarı sadece sunucuda durur, istemciye hiç gitmez ----
// Kurulum: sunucuda YT_KEY ortam değişkenini ayarla (Render: Environment bölümü). İsteğe bağlı: YT_REGION (varsayılan TR).
// GET /api/home            -> bölgenin popüler videoları
// GET /api/home?q=arama    -> arama sonuçları
// Cevap: { items: [{ i: videoId, t: başlık, c: kanal }] }  ya da  { error, message }
const YT_KEY = process.env.YT_KEY || '';
const YT_REGION = (process.env.YT_REGION || 'TR').toUpperCase().slice(0, 2);
const HOME_TTL = 10 * 60 * 1000;            // aynı arama 10 dk boyunca önbellekten gelir (kota harcamaz)
const DAILY_BUDGET = 9000;                  // ücretsiz günlük kota 10.000 birim; arama 100, popüler 1 birim
const homeCache = new Map();                // anahtar -> { at, items }
const ipHits = new Map();                   // ip -> son isteklerin zamanları
let budget = { day: '', used: 0 };
const decodeEnt = (s) => String(s || '')
  .replace(/&#(\d+);/g, (_m, n) => String.fromCodePoint(Number(n)))
  .replace(/&#x([0-9a-f]+);/gi, (_m, n) => String.fromCodePoint(parseInt(n, 16)))
  .replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&');
function ytGet(pathName, params) {
  const u = new URL('https://www.googleapis.com/youtube/v3/' + pathName);
  Object.entries(params).forEach(([k, v]) => u.searchParams.set(k, v));
  u.searchParams.set('key', YT_KEY);
  return new Promise((resolve, reject) => {
    const rq = https.get(u, { timeout: 8000 }, (r) => {
      let b = ''; r.setEncoding('utf8');
      r.on('error', reject);
      r.on('data', (c) => { b += c; if (b.length > 2e6) r.destroy(new Error('büyük')); });
      r.on('end', () => { try { resolve({ status: r.statusCode, json: JSON.parse(b) }); } catch (e) { reject(e); } });
    });
    rq.on('error', reject);
    rq.on('timeout', () => rq.destroy(new Error('zaman aşımı')));
  });
}
function apiHome(req, res) {
  const out = (code, obj) => {
    res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' });
    res.end(JSON.stringify(obj));
  };
  if (req.method !== 'GET') return out(405, { error: 'method', message: 'Sadece GET' });

  // Kota korunsun: IP başına dakikada en fazla 20 istek
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  const now = Date.now();
  const hits = (ipHits.get(ip) || []).filter((t) => now - t < 60000);
  if (hits.length >= 20) return out(429, { error: 'rate', message: 'Çok sık istek, biraz bekle' });
  hits.push(now); ipHits.set(ip, hits);
  if (ipHits.size > 500) for (const [k, v] of ipHits) if (!v.some((t) => now - t < 60000)) ipHits.delete(k);

  let q = '';
  try { q = (new URL(req.url, 'http://x').searchParams.get('q') || '').replace(/\s+/g, ' ').trim().slice(0, 80); } catch {}
  const key = q ? 's:' + q.toLowerCase() : 'pop';
  const hit = homeCache.get(key);
  if (hit && now - hit.at < HOME_TTL) return out(200, { items: hit.items, cached: true });
  // Anahtar yoksa / kota dolduysa / API hata verdiyse: YouTube sayfasından anahtarsız okunur
  const save = (items) => { if (homeCache.size >= 200) homeCache.delete(homeCache.keys().next().value); homeCache.set(key, { at: Date.now(), items }); };
  const fallback = (why) => scrapeList(q || 'pop').then((items) => {
    if (!items.length) throw new Error('boş');
    save(items); out(200, { items, scraped: true });
  }).catch((e) => out(502, { error: 'api', message: why || ('YouTube listesi okunamadı: ' + e.message) }));
  if (!YT_KEY) return fallback();

  const day = new Date().toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' }); // YouTube kotası Pasifik saatiyle gece yarısı yenilenir
  if (budget.day !== day) budget = { day, used: 0 };
  const cost = q ? 100 : 1;
  if (budget.used + cost > DAILY_BUDGET) return fallback();
  budget.used += cost;

  const job = q
    ? ytGet('search', { part: 'snippet', type: 'video', maxResults: '50', q, regionCode: YT_REGION, fields: 'items(id/videoId,snippet(title,channelTitle))' })
    : ytGet('videos', { part: 'snippet', chart: 'mostPopular', maxResults: '50', regionCode: YT_REGION, fields: 'items(id,snippet(title,channelTitle))' });
  job.then(({ status, json }) => {
    if (status !== 200) {
      const e0 = json && json.error;
      if (e0 && ((e0.errors && e0.errors[0] && e0.errors[0].reason === 'quotaExceeded') || e0.status === 'RESOURCE_EXHAUSTED')) {
        budget.used = DAILY_BUDGET; // YouTube "kota doldu" dedi (sunucu uyuyup sayaç sıfırlanmış olabilir): gün değişene kadar sorma
        return fallback();
      }
      budget.used -= cost; // başarısız istek kotadan sayılmasın
      return fallback();
    }
    const items = (json.items || []).map((x) => ({
      i: String((q ? x.id && x.id.videoId : x.id) || ''),
      t: decodeEnt(x.snippet && x.snippet.title).slice(0, 100),
      c: decodeEnt(x.snippet && x.snippet.channelTitle).slice(0, 60),
    })).filter((x) => /^[\w-]{11}$/.test(x.i) && x.t);
    save(items);
    out(200, { items });
  }).catch(() => { budget.used -= cost; fallback(); });
}
// YouTube sayfasını indirip içindeki video listesini çıkarır (API anahtarı gerekmez)
const ytScrape = require('./ytscrape.js');
function scrapeList(q, redirects = 3) {
  const get = (url, left) => new Promise((resolve, reject) => {
    const rq = https.get(url, { headers: ytScrape.HEADERS, timeout: 10000 }, (r) => {
      if ([301, 302, 303, 307, 308].includes(r.statusCode) && r.headers.location && left > 0) { r.resume(); return resolve(get(new URL(r.headers.location, url).toString(), left - 1)); }
      if (r.statusCode !== 200) { r.resume(); return reject(new Error('HTTP ' + r.statusCode)); }
      let b = ''; r.setEncoding('utf8');
      r.on('data', (c) => { b += c; if (b.length > 8e6) r.destroy(new Error('büyük')); });
      r.on('end', () => resolve(b)); r.on('error', reject);
    });
    rq.on('error', reject);
    rq.on('timeout', () => rq.destroy(new Error('zaman aşımı')));
  });
  return get(ytScrape.urlFor(q), redirects).then(ytScrape.parse);
}

// Render ücretsiz planı 15 dk istek gelmezse sunucuyu uyutur: kendi adresine düzenli istek atarak uyanık kalır
if (process.env.RENDER_EXTERNAL_URL) {
  setInterval(() => { https.get(process.env.RENDER_EXTERNAL_URL, (r) => r.resume()).on('error', () => {}); }, 10 * 60 * 1000);
  console.log('Kendi kendine ping açık: ' + process.env.RENDER_EXTERNAL_URL);
}
wss.on('error', (e) => console.error('Sunucu hatasi:', e.message)); // port doluysa uygulama cokmesin
const rooms = new Map(); // id -> { id, name, hash, peers: Set(ws) }

const say = (ws, msg) => ws.readyState === 1 && ws.send(JSON.stringify(msg));
const hash = (s) => crypto.createHash('sha256').update(String(s)).digest();
// Şifre asla istemciye gönderilmez, sadece şifreli olup olmadığı gider
// Profil (fotoğraf / afiş / renk): sadece resim veri adresi ve renk kodu kabul edilir
const SMALL = 64 * 1024;
const IMG_RE = /^data:image\/(png|jpeg|webp|gif);base64,[A-Za-z0-9+\/=]+$/;
const cleanProfile = (p) => ({
  avatar: typeof p.avatar === 'string' && p.avatar.length <= 900000 && IMG_RE.test(p.avatar) ? p.avatar : null,
  banner: typeof p.banner === 'string' && p.banner.length <= 1300000 && IMG_RE.test(p.banner) ? p.banner : null,
  color: typeof p.color === 'string' && /^#[0-9a-f]{6}$/i.test(p.color) ? p.color : '#7ee0c3',
});
const MAX_ROOM = 8; // bir odaya en fazla bu kadar kişi (herkes herkese bağlandığı için daha fazlası zorlar)
// Lobi ön izlemesi: yayın yapanın 10 dk'da bir gönderdiği küçük JPEG. Şifreli odaların ön izlemesi hiç paylaşılmaz.
const THUMB_RE = /^data:image\/jpeg;base64,[A-Za-z0-9+\/=]+$/;
const THUMB_MAX = 50000;
// Yetki: odayı açan (owner) herkese ya da tek tek kişilere yayın / gezme izni verebilir
const permsOf = (r) => ({ owner: r.owner, all: !!r.all, allowed: [...r.allowed] });
const sendPerms = (r) => r.peers.forEach((p) => say(p, { type: 'perms', perms: permsOf(r) }));
// Aynı anda tek kişi yayın yapabilir (herkes herkese bağlandığı için birden fazla yayın bağlantıyı boğar)
const streamerOf = (r) => ({ id: r.streamer || null, nick: r.streamerNick || '' });
const sendStreamer = (r) => { r.rc = null; r.peers.forEach((p) => { say(p, { type: 'streamer', ...streamerOf(r) }); say(p, { type: 'rc-state', id: null }); }); }; // yayıncı değişince uzaktan kontrol biter
const sendRc = (r, nick) => r.peers.forEach((p) => say(p, { type: 'rc-state', id: r.rc || null, nick: nick || '' }));
const canControl = (r, ws) => ws.id === r.owner || r.all || r.allowed.has(ws.id);
const info = (r) => ({ id: r.id, name: r.name, locked: !!r.hash, approve: !!r.approve, count: r.peers.size, max: r.max, thumbAt: r.thumb && !r.hash && !r.approve ? r.thumb.at : 0 });
// Katılma onayı: onaylı odada giren kişi bekleme listesine alınır, oda sahibi kabul ederse girer (60 sn içinde yanıt yoksa reddedilir)
const ownerWs = (r) => [...r.peers].find((p) => p.id === r.owner);
const askOwner = (r, p) => { const o = ownerWs(r); if (o) say(o, { type: 'join-ask', id: p.id, nick: p.nick }); };
function dropPending(ws) {
  clearTimeout(ws.pendT);
  const pr = ws.pendRoom && rooms.get(ws.pendRoom);
  ws.pendRoom = null;
  if (pr && pr.pending && pr.pending.delete(ws.id)) { const o = ownerWs(pr); if (o) say(o, { type: 'join-cancel', id: ws.id }); }
}
// Sunucu tarayıcısı: uygulamanın (main.js) açtığı gizli bir tarayıcı; görüntüsü JPEG kareleri olarak, girişleri odadakilerden gelir
let sb = null; // { room, url }
const sbPeers = () => { const r = sb && rooms.get(sb.room); return r ? [...r.peers] : []; };
wss.sbSend = (buf) => sbPeers().forEach((p) => { if (p.readyState === 1 && p.bufferedAmount < 200000) p.send(buf, { binary: true }); });
wss.sbNotify = (m) => { if (sb && m.url) sb.url = m.url; sbPeers().forEach((p) => say(p, m)); };
const roomList = () => [...rooms.values()].map(info);

// Odada olmayan (lobideki) herkese güncel listeyi gönder
function broadcastList() {
  const list = roomList();
  wss.clients.forEach((c) => { if (!c.room) say(c, { type: 'rooms', rooms: list }); });
}

const REJOIN_MS = 3 * 60 * 1000; // kopan kişi bu süre içinde dönerse onaysız girer

function enter(ws, r) {
  const others = [...r.peers];
  ws.room = r.id;
  r.peers.add(ws);
  // Giren kişiye kendi kimliği ve odadakilerin kimlikleri gider; herkes herkesle ayrı bağlanır
  say(ws, { type: 'joined', room: info(r), perms: permsOf(r), streamer: streamerOf(r), you: ws.id, nick: ws.nick, peers: others.map((p) => ({ id: p.id, nick: p.nick, profile: p.profile || null })) });
  others.forEach((p) => say(p, { type: 'peer-joined', id: ws.id, nick: ws.nick, profile: ws.profile || null }));
  if (sb && sb.room === r.id) say(ws, { type: 'sb-state', on: true, url: sb.url || '' });
  broadcastList();
}

function leave(ws) {
  dropPending(ws); // onay beklerken çıkarsa listeden düşer
  const r = rooms.get(ws.room);
  ws.room = null;
  if (!r) return;
  r.peers.delete(ws);
  if (r.peers.size < 2) r.browsing = false; // tek kişi kalınca uygulama gezmeden kendisi çıkar; yayın kilitli kalmasın
  if (sb && sb.host === ws) { sb = null; r.peers.forEach((p) => say(p, { type: 'sb-state', on: false })); } // tarayıcıyı çalıştıran çıktı
  if (r.thumb && r.thumb.by === ws.id) r.thumb = null; // yayıncı çıkınca ön izleme de kalkar
  r.allowed.delete(ws.id);
  if (r.rc === ws.id) { r.rc = null; sendRc(r); } // kontrol eden çıktı
  if (r.streamer === ws.id) { r.streamer = null; r.streamerNick = ''; sendStreamer(r); } // yayıncı çıkınca yayın hakkı boşalır
  if (r.owner === ws.id && r.peers.size) { r.owner = [...r.peers][0].id; sendPerms(r); if (r.pending) r.pending.forEach((p) => askOwner(r, p)); } // oda sahibi çıkarsa sıradaki devralır; bekleyenler yeni sahibe sorulur
  r.peers.forEach((p) => say(p, { type: 'left', id: ws.id }));
  if (!r.peers.size && r.pending) r.pending.forEach((p) => { clearTimeout(p.pendT); p.pendRoom = null; say(p, { type: 'error', reason: 'yok' }); });
  if (!r.peers.size) { if (sb && sb.room === r.id) { sb = null; wss.emit('sb-close'); } rooms.delete(r.id); }
  broadcastList();
}

// Canlılık kontrolü: Cloudflare tüneli ve bazı ağlar sessiz kalan bağlantıyı ~100 sn sonra keser.
// Düzenli ping bağlantıyı açık tutar (kimse sunucudan atılmaz).
// Ölü bağlantı temizliği: telefon arka plana alınınca/ağ değişince bağlantı sessizce ölür ve sunucuda "hayalet" olarak odada yer kaplar.
// Art arda 3 ping'e (~75 sn) yanıt vermeyen bağlantı kapatılır; tarayıcılar ping'e kendiliğinden yanıt verir, normal kullanıcı etkilenmez.
const heartbeat = setInterval(() => {
  wss.clients.forEach((c) => {
    c.missed = (c.missed || 0) + 1;
    if (c.missed > 3) { try { c.terminate(); } catch {} return; }
    try { c.ping(); } catch {}
  });
}, 25000);
wss.on('close', () => clearInterval(heartbeat));

wss.on('connection', (ws, req) => {
  ws.id = crypto.randomBytes(4).toString('hex');
  ws.ip = String((req && (req.headers['x-forwarded-for'] || (req.socket && req.socket.remoteAddress))) || '').split(',')[0].trim();
  // Dinleyici olmazsa bozuk / aşırı büyük tek bir mesaj bütün sunucuyu (uygulama içindeyse uygulamayı) çökertir
  ws.on('error', (e) => console.error('Bağlantı hatası:', e.message));
  ws.on('pong', () => { ws.missed = 0; });
  const bn = banOf(ws.ip);
  if (bn) { say(ws, { type: 'banned', reason: bn.reason, until: bn.until }); setTimeout(() => { try { ws.close(); } catch {} }, 300); return; }
  const onMessage = (raw, isBinary) => {
    if (isBinary && ws.hf) { const hr = rooms.get(ws.room); if (hr) hr.peers.forEach((p) => { if (p !== ws && p.readyState === 1 && p.bufferedAmount < 1500000) p.send(raw, { binary: true }); }); return; } // ortak anasayfa ekran görüntüsü kareleri
    if (isBinary) { // uzaktaki ev sahibinin gönderdiği sunucu tarayıcısı kareleri: odadakilere aktar
      if (sb && sb.host === ws) { const rr = rooms.get(sb.room); if (rr) rr.peers.forEach((p) => { if (p !== ws && p.readyState === 1 && p.bufferedAmount < 1500000) p.send(raw, { binary: true }); }); }
      return;
    }
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (raw.length > SMALL && m.type !== 'profile' && !(m.type === 'report' && raw.length <= 1500000)) return;
    if (m.type === 'report') return addReport(ws, m);

    if (m.type === 'ping') return say(ws, { type: 'pong' }); // istemci canlılık sinyali

    // Profil: sunucuda tutulur (sonradan girenlere gider) ve odadakilere iletilir
    if (m.type === 'profile') {
      ws.profile = cleanProfile(m);
      const pr = rooms.get(ws.room);
      if (pr) pr.peers.forEach((p) => p !== ws && say(p, { type: 'profile', id: ws.id, profile: ws.profile }));
      return;
    }

    // Oda açarken ya da katılırken verilen ad; boşsa "Misafir"
    if (m.type === 'create' || m.type === 'join') { ws.nick = String(m.nick || '').trim().slice(0, 20) || 'Misafir'; ws.cid = String(m.cid || '').replace(/[^\w-]/g, '').slice(0, 40); }

    if (m.type === 'list') return say(ws, { type: 'rooms', rooms: roomList() });

    // Lobideki biri bir odanın ön izlemesini ister (şifreli odalara verilmez)
    if (m.type === 'thumb-get') {
      const tr = rooms.get(String(m.room));
      if (tr && !tr.hash && !tr.approve && tr.thumb) say(ws, { type: 'thumb', room: tr.id, at: tr.thumb.at, ago: Date.now() - tr.thumb.at, img: tr.thumb.img });
      return;
    }

    if (m.type === 'create') {
      if (ws.room) return;
      dropPending(ws);
      const name = String(m.name || '').trim().slice(0, 30) || 'İsimsiz oda';
      const password = String(m.password || '').slice(0, 50);
      const max = Math.min(Math.max(parseInt(m.max, 10) || 2, 2), MAX_ROOM);
      const r = {
        id: crypto.randomBytes(4).toString('hex'),
        name,
        max,
        hash: password ? hash(password) : null, // boşsa şifresiz oda
        approve: m.approve === true, // true ise girmek için oda sahibinin onayı gerekir
        pending: new Map(), // onay bekleyenler: kimlik -> bağlantı
        recent: new Map(), // bağlantısı kopan (kendi çıkmayan) kişiler: cid -> { at, owner }; kısa süre içinde dönerlerse onay istenmez
        peers: new Set(),
        owner: ws.id,
        all: false,
        allowed: new Set(),
        streamer: null,
        streamerNick: '',
        rc: null, // yayıncının ekranını uzaktan kontrol etmesine izin verilen kişi
        browsing: false, // gezme / birlikte izleme açık mı (yayınla aynı anda açılamaz)
      };
      rooms.set(r.id, r);
      return enter(ws, r);
    }

    if (m.type === 'join') {
      if (ws.room) return;
      dropPending(ws); // başka odada beklerken yeni odaya girmeye çalışırsa eski bekleme düşer
      const r = rooms.get(String(m.room));
      if (!r) return say(ws, { type: 'error', reason: 'yok' });
      // Aynı cihaz geri geliyorsa (kimlik aynı) odada duran eski "hayalet" bağlantısı onunla değiştirilir
      const ghost = ws.cid ? [...r.peers].find((p) => p !== ws && p.cid === ws.cid) : null;
      if (!ghost && r.peers.size >= r.max) return say(ws, { type: 'error', reason: 'dolu' });
      if (r.hash && !crypto.timingSafeEqual(hash(m.password || ''), r.hash)) {
        return say(ws, { type: 'error', reason: 'sifre' });
      }
      // Bağlantısı yakın zamanda kopan (kendi çıkmayan) kişi aynı cihazla geri geliyorsa onay sorulmaz
      const back = ws.cid && r.recent.get(ws.cid);
      const fresh = !!back && Date.now() - back.at < REJOIN_MS;
      if (back) r.recent.delete(ws.cid);
      if (ghost) {
        if (r.owner === ghost.id) r.owner = ws.id; // oda sahibiyse sahiplik geri gelen bağlantıya geçer
        ws.room = r.id; r.peers.add(ws);            // oda boşalıp silinmesin diye geçici eklenir
        leave(ghost);
        r.peers.delete(ws); ws.room = null;
        try { ghost.close(); } catch {}
        return enter(ws, r);
      }
      if (fresh) {
        const regain = back.owner && r.owner !== ws.id; // oda sahibiyse yetkisi geri gelir
        if (regain) r.owner = ws.id;
        enter(ws, r);
        if (regain) sendPerms(r);
        return;
      }
      if (r.approve && r.peers.size) {
        if (ws.pendRoom) return; // zaten bekliyor
        if (r.pending.size >= 5) return say(ws, { type: 'error', reason: 'kalabalik' });
        ws.pendRoom = r.id;
        r.pending.set(ws.id, ws);
        ws.pendT = setTimeout(() => {
          if (r.pending.delete(ws.id)) { ws.pendRoom = null; say(ws, { type: 'error', reason: 'onaysiz' }); const o = ownerWs(r); if (o) say(o, { type: 'join-cancel', id: ws.id }); }
        }, 60000);
        say(ws, { type: 'join-wait', room: r.name });
        askOwner(r, ws);
        return;
      }
      return enter(ws, r);
    }

    if (m.type === 'leave') return leave(ws);

    const r = rooms.get(ws.room);
    if (!r) return;

    // Oda sahibi onay bekleyen birini kabul eder ya da reddeder
    if (m.type === 'join-answer') {
      if (ws.id !== r.owner || !r.pending) return;
      const p = r.pending.get(String(m.id));
      if (!p) return;
      r.pending.delete(p.id); clearTimeout(p.pendT); p.pendRoom = null;
      if (m.allow === true && p.readyState === 1 && !p.room) {
        if (r.peers.size >= r.max) return say(p, { type: 'error', reason: 'dolu' });
        return enter(p, r);
      }
      return say(p, { type: 'error', reason: 'red' });
    }

    // Sunucu tarayıcısı: açma / kapama izinli kişilerden, fare-klavye olayları odadaki herkesten
    if (m.type === 'home-ev') { if (!canControl(r, ws) || !m.ev || typeof m.ev !== 'object') return; r.peers.forEach((p) => { if (p.hf && p !== ws) say(p, { type: 'home-ev', ev: m.ev }); }); return; } // karşıdan tıklama / kaydırma, yayın yapana gider
    if (m.type === 'home-stream') { ws.hf = false; return; } // ekran görüntüsü akışı kaldırıldı (ortak anasayfa artık sadece liste): eski istemciler yayın açamaz
    if (m.type === 'sb-open') {
      if (!canControl(r, ws)) return;
      const remote = !wss.listenerCount('sb-open'); // Render gibi uygulamasız sunucu: tarayıcı, açan kişinin bilgisayarında çalışır
      if (remote && !m.host) return say(ws, { type: 'sb-state', on: false, error: 'Ortak Google için masaüstü uygulamasının yeni sürümünü kullan' });
      if (sb && sb.room !== r.id) return say(ws, { type: 'sb-state', on: false, error: 'Sunucu tarayıcısı başka bir odada açık' });
      if (!sb) { sb = { room: r.id, url: '', host: remote ? ws : null }; if (remote) say(ws, { type: 'sb-host' }); else wss.emit('sb-open'); }
      return r.peers.forEach((p) => say(p, { type: 'sb-state', on: true, url: sb.url }));
    }
    if (m.type === 'sb-close') {
      if (!canControl(r, ws) || !sb || sb.room !== r.id) return;
      sb = null; wss.emit('sb-close');
      return r.peers.forEach((p) => say(p, { type: 'sb-state', on: false }));
    }
    if (m.type === 'sb-ev') {
      if (sb && sb.room === r.id && m.ev && typeof m.ev === 'object') { if (sb.host) say(sb.host, { type: 'sb-ev', ev: m.ev }); else wss.emit('sb-ev', m.ev); }
      return;
    }
    if (m.type === 'sb-url') { if (sb && sb.host === ws && typeof m.url === 'string') wss.sbNotify({ type: 'sb-url', url: m.url.slice(0, 2000) }); return; }

    // Yayın hakkı: boşsa verilir, doluysa reddedilir
    if (m.type === 'stream-start') {
      if (!canControl(r, ws)) return say(ws, { type: 'stream-denied', by: null, reason: 'izin' });
      if (r.browsing) return say(ws, { type: 'stream-denied', by: null, reason: 'gezme' }); // gezme açıkken yayın açılmaz
      if (r.streamer && r.streamer !== ws.id && [...r.peers].some((p) => p.id === r.streamer)) {
        return say(ws, { type: 'stream-denied', by: r.streamerNick || 'Başka biri', reason: 'dolu' });
      }
      r.streamer = ws.id; r.streamerNick = ws.nick || 'Misafir';
      say(ws, { type: 'stream-ok' });
      return sendStreamer(r);
    }
    if (m.type === 'stream-stop') {
      if (r.streamer === ws.id) { r.streamer = null; r.streamerNick = ''; sendStreamer(r); }
      return;
    }

    // Yayın devri: yayıncı (ya da oda sahibi) yayın hakkını odadaki başka birine verir
    if (m.type === 'stream-give') {
      const t = [...r.peers].find((p) => p.id === m.to);
      if (!t || t === ws || (ws.id !== r.streamer && ws.id !== r.owner)) return;
      r.allowed.add(t.id);
      r.streamer = null; r.streamerNick = '';
      sendPerms(r); sendStreamer(r);
      return say(t, { type: 'stream-offer', from: ws.nick || 'Misafir' });
    }

    // Uzaktan kontrol: izleyen istek yollar, SADECE yayıncı izin verebilir; olaylar sadece yayıncıya gider
    if (m.type === 'rc-ask') {
      const s = [...r.peers].find((p) => p.id === r.streamer);
      if (s && s !== ws) say(s, { type: 'rc-ask', from: ws.id, nick: ws.nick || 'Misafir' });
      return;
    }
    if (m.type === 'rc-grant') {
      if (ws.id !== r.streamer) return;
      const t = [...r.peers].find((p) => p.id === m.to);
      if (!t || t === ws) return;
      if (m.allow) { r.rc = t.id; sendRc(r, t.nick); } else if (r.rc === t.id) { r.rc = null; sendRc(r); }
      else say(t, { type: 'rc-state', id: r.rc || null, denied: true });
      return;
    }
    if (m.type === 'rc-release') { if (r.rc === ws.id) { r.rc = null; sendRc(r); } return; }
    if (m.type === 'rc-ev') {
      if (r.rc !== ws.id) return;
      const s = [...r.peers].find((p) => p.id === r.streamer);
      if (s) say(s, { type: 'rc-ev', ev: m.ev });
      return;
    }

    // Oda sahibi izin verir / geri alır (id: kişi kimliği ya da '*' = herkes)
    if (m.type === 'perm') {
      if (ws.id !== r.owner) return;
      if (m.id === '*') r.all = !!m.allow;
      else if (m.id !== r.owner && [...r.peers].some((p) => p.id === m.id)) { if (m.allow) r.allowed.add(m.id); else r.allowed.delete(m.id); }
      else return;
      return sendPerms(r);
    }

    // Yayıncı odanın ön izlemesini günceller (img: null ise kaldırır)
    if (m.type === 'thumb') {
      if (!canControl(r, ws)) return;
      if (m.img === null) {
        if (r.thumb && r.thumb.by === ws.id) { r.thumb = null; broadcastList(); }
        return;
      }
      if (typeof m.img !== 'string' || m.img.length > THUMB_MAX || !THUMB_RE.test(m.img)) return;
      say(ws, { type: 'thumb-ok' }); // yayıncıya: sunucu ön izlemeyi aldı
      const now = Date.now();
      if (now - (ws.lastThumb || 0) < 10000) return; // sık göndermeyi engelle
      ws.lastThumb = now;
      r.thumb = { img: m.img, at: now, by: ws.id };
      broadcastList();
      return;
    }

    // WebRTC sinyali sadece hedef kişiye gider, kimden geldiği sunucu tarafından yazılır
    if (m.type === 'signal') {
      const target = [...r.peers].find((p) => p.id === m.to);
      if (target) say(target, { type: 'signal', from: ws.id, description: m.description, candidate: m.candidate });
      return;
    }

    // Sohbet ve birlikte gezinme olayları odadaki herkese iletilir
    if (m.type !== 'chat' && m.type !== 'sync') return;
    // Video önerisi: izni olmayan da gönderebilir. Sunucu temiz bir mesaj üretir (isim sunucudan gelir, sahte olamaz); 2 sn'de bir
    if (m.type === 'sync' && m.kind === 'suggest') {
      if (Date.now() - (ws.lastSuggest || 0) < 2000) return;
      const i = String(m.i || ''), t = String(m.t || '').slice(0, 100);
      if (!/^[\w-]{11}$/.test(i) || !t) return;
      ws.lastSuggest = Date.now();
      const out = { type: 'sync', kind: 'suggest', i, t, c: String(m.c || '').slice(0, 60), by: ws.nick || 'Misafir', from: ws.id };
      r.peers.forEach((p) => say(p, out)); // gönderen de görür
      return;
    }
    // İzni olmayanlar gezme/yayın yönetimi olaylarını gönderemez (sadece reklam bildirimi serbest)
    if (m.type === 'sync' && m.kind !== 'ad' && m.kind !== 'ask' && m.kind !== 'mbuf' && m.kind !== 'vbuf' && m.kind !== 'cping' && m.kind !== 'cpong' && m.kind !== 'plat' && !canControl(r, ws)) return;
    // Gezme / birlikte izleme ile yayın aynı anda açılamaz: aynı anda tek iş yapılır
    if (m.type === 'sync' && m.kind === 'mode') {
      if (m.mode === 'browser') {
        if (r.streamer && [...r.peers].some((p) => p.id === r.streamer)) return say(ws, { type: 'browse-denied', by: r.streamerNick || 'Başka biri' });
        r.browsing = true;
      } else r.browsing = false;
    }
    if (m.type === 'chat') { m.text = String(m.text || '').slice(0, 500); m.nick = ws.nick; m.id = ws.id; }
    r.peers.forEach((p) => p !== ws && say(p, m));
  };
  // Beklenmedik biçimde veri gelirse (ör. ad yerine nesne) sadece o mesaj atlanır
  ws.on('message', (raw, isBinary) => {
    try { onMessage(raw, isBinary); } catch (e) { console.error('Mesaj işlenemedi:', e.message); }
  });

  ws.on('close', () => {
    // Kendi çıkmadıysa (bağlantı koptuysa) kısa süre hatırla: aynı cihaz dönünce onay istenmesin
    const r = ws.cid && ws.room && rooms.get(ws.room);
    if (r && r.recent) {
      const now = Date.now();
      r.recent.forEach((v, k) => { if (now - v.at > REJOIN_MS) r.recent.delete(k); });
      r.recent.set(ws.cid, { at: now, owner: r.owner === ws.id });
    }
    leave(ws);
  });
});

// ============ YÖNETİCİ PANELİ ============
// Kurulum: sunucuda ADMIN_TOKEN ortam değişkenini (uzun, tahmin edilemez bir parola) ayarla; panel /admin adresinde açılır.
// Yasaklar ve şikayetler ADMIN_DATA (varsayılan admin-data.json) dosyasında tutulur. Render ücretsiz planda dosya yeniden başlatınca silinebilir.
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || '';
const ADMIN_FILE = process.env.ADMIN_DATA || path.join(__dirname, 'admin-data.json');
let adm = { bans: {}, reports: [] }; // bans: ip -> { until (0 = süresiz), reason, at }
try { adm = Object.assign(adm, JSON.parse(fs.readFileSync(ADMIN_FILE, 'utf8'))); } catch {}
let admSaveT;
const admSave = () => { clearTimeout(admSaveT); admSaveT = setTimeout(() => { try { fs.writeFileSync(ADMIN_FILE, JSON.stringify(adm)); } catch {} }, 500); };
function banOf(ip) {
  const b = adm.bans[ip];
  if (!b) return null;
  if (b.until && b.until < Date.now()) { delete adm.bans[ip]; admSave(); return null; }
  return b;
}
function addReport(ws, m) {
  if (Date.now() - (ws.lastReport || 0) < 30000) return say(ws, { type: 'report-denied', reason: 'sik' });
  ws.lastReport = Date.now();
  const r = rooms.get(ws.room);
  const t = r && [...r.peers].find((p) => p.id === m.targetId);
  const img = typeof m.img === 'string' && m.img.length <= 1400000 && /^data:image\/(png|jpeg|webp|gif);base64,[A-Za-z0-9+\/=]+$/.test(m.img) ? m.img : null;
  const c = m.ctx && typeof m.ctx === 'object' ? m.ctx : {};
  adm.reports.unshift({
    id: crypto.randomBytes(4).toString('hex'), at: Date.now(),
    kind: m.kind === 'user' ? 'user' : 'bug', text: String(m.text || '').slice(0, 2000), img,
    from: { id: ws.id, nick: ws.nick || '', ip: ws.ip },
    target: t ? { id: t.id, nick: t.nick || '', ip: t.ip } : null,
    room: r ? { id: r.id, name: r.name } : null,
    ctx: { version: String(c.version || '').slice(0, 20), ua: String(c.ua || '').slice(0, 300), status: String(c.status || '').slice(0, 200), mode: String(c.mode || '').slice(0, 30) },
  });
  adm.reports.length = Math.min(adm.reports.length, 200);
  admSave();
  say(ws, { type: 'report-ok' });
}
function admBan(ip, minutes, reason) {
  if (!ip) return;
  adm.bans[ip] = { until: minutes > 0 ? Date.now() + minutes * 60000 : 0, reason: String(reason || '').slice(0, 100), at: Date.now() };
  admSave();
  [...wss.clients].filter((c) => c.ip === ip).forEach((c) => {
    say(c, { type: 'banned', reason: adm.bans[ip].reason, until: adm.bans[ip].until });
    leave(c);
    setTimeout(() => { try { c.close(); } catch {} }, 300);
  });
}
function adminState() {
  const ps = (p) => ({ id: p.id, nick: p.nick || '', ip: p.ip });
  return {
    online: wss.clients.size,
    rooms: [...rooms.values()].map((r) => ({ id: r.id, name: r.name, locked: !!r.hash, max: r.max, owner: r.owner, streamer: r.streamer || null, peers: [...r.peers].map(ps) })),
    bans: Object.entries(adm.bans).map(([ip, b]) => ({ ip, ...b })),
    reports: adm.reports,
  };
}
function adminHttp(req, res) {
  const pth = String(req.url || '').split('?')[0];
  if (pth === '/admin') { res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' }); return res.end(ADMIN_HTML); }
  const json = (code, o) => { res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(o)); };
  if (req.method !== 'POST') return json(405, { error: 'method' });
  let body = '';
  req.on('data', (d) => { body += d; if (body.length > 10000) req.destroy(); });
  req.on('end', () => {
    let m; try { m = JSON.parse(body); } catch { return json(400, { error: 'json' }); }
    if (!m || typeof m !== 'object') return json(400, { error: 'json' });
    try {
    const given = crypto.createHash('sha256').update(String(m.token || '')).digest();
    if (!ADMIN_TOKEN || !crypto.timingSafeEqual(given, crypto.createHash('sha256').update(ADMIN_TOKEN).digest())) return json(401, { error: ADMIN_TOKEN ? 'parola' : 'ADMIN_TOKEN ayarlı değil' });
    const find = (id) => [...wss.clients].find((c) => c.id === id);
    switch (m.action) {
      case 'close-room': { const r = rooms.get(String(m.id)); if (r) [...r.peers].forEach((p) => { say(p, { type: 'room-closed' }); leave(p); }); break; }
      case 'kick': { const c = find(String(m.id)); if (c) { say(c, { type: 'kicked', reason: String(m.reason || '').slice(0, 100) }); leave(c); } break; }
      case 'ban': { const c = find(String(m.id)); admBan(c ? c.ip : String(m.ip || ''), Math.max(0, parseInt(m.minutes, 10) || 0), m.reason); break; }
      case 'unban': delete adm.bans[String(m.ip)]; admSave(); break;
      case 'announce': { const t = String(m.text || '').trim().slice(0, 300); if (t) wss.clients.forEach((c) => say(c, { type: 'announce', text: t })); break; }
      case 'del-report': adm.reports = adm.reports.filter((x) => x.id !== m.id); admSave(); break;
      case 'state': break;
      default: return json(400, { error: 'action' });
    }
    json(200, adminState());
    } catch (e) { console.error('Yönetici isteği işlenemedi:', e.message); if (!res.headersSent) json(400, { error: 'istek' }); }
  });
}
const ADMIN_HTML = `<!doctype html><html lang="tr"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Tablysync · Yönetici</title>
<style>
:root{--bg:#15131f;--panel:#1f1b30;--line:#352f4f;--text:#f4effb;--muted:#a69fc2;--accent:#ffb75e;--accent-text:#2a1a05;--danger:#ff8a8a;--ok:#7ee0c3;--r-lg:22px;--r-md:14px;--r-sm:10px;--glow:rgba(255,183,94,.18)}
*{box-sizing:border-box}[hidden]{display:none!important}
html,body{margin:0}
body{background:radial-gradient(1000px 460px at 50% -140px,var(--glow),transparent 72%),var(--bg);background-attachment:fixed;color:var(--text);font:15px/1.5 "Segoe UI Variable Text","Segoe UI",system-ui,sans-serif;min-height:100vh}
.wrap{max-width:920px;margin:0 auto;padding:16px 16px 72px}
.wordmark{font-family:Georgia,"Times New Roman",serif;font-size:22px;letter-spacing:-.01em;font-weight:600}
.muted{color:var(--muted);font-size:13px}
button,input,textarea{font:inherit;color:var(--text)}
input,textarea{background:rgba(255,255,255,.05);border:1px solid var(--line);border-radius:var(--r-sm);padding:10px 12px;width:100%}
textarea{resize:vertical;min-height:96px}
input:focus,textarea:focus,button:focus-visible{outline:2px solid var(--accent);outline-offset:1px;border-color:transparent}
.btn{cursor:pointer;border:1px solid var(--line);background:rgba(255,255,255,.07);border-radius:999px;padding:9px 18px;font-weight:550;transition:background-color .15s,transform .08s}
.btn:hover{background:rgba(255,255,255,.13)}.btn:active{transform:translateY(1px)}
.btn.primary{background:var(--accent);border-color:var(--accent);color:var(--accent-text);font-weight:650}
.btn.primary:hover{background:#ffc67f}
.btn.danger{color:var(--danger);border-color:rgba(255,138,138,.45);background:rgba(255,138,138,.08)}
.btn.danger:hover{background:rgba(255,138,138,.18)}
.btn.sm{padding:5px 13px;font-size:13px}
.btn:disabled{opacity:.5;cursor:default}

/* Giriş */
#login{min-height:100vh;display:grid;place-items:center;padding:16px}
#login .card{width:min(380px,100%);padding:26px;display:flex;flex-direction:column;gap:14px}
#login .wordmark{font-size:28px}
.pw{display:flex;gap:8px}
.err{color:var(--danger);font-size:13px;min-height:18px}

/* Üst bar */
.top{display:flex;align-items:center;gap:10px;flex-wrap:wrap;padding:6px 0 14px}
.top .tag{font-size:12px;padding:2px 10px;border-radius:999px;background:rgba(255,183,94,.16);color:var(--accent);border:1px solid rgba(255,183,94,.35)}
.top .sp{flex:1}
.live{display:flex;align-items:center;gap:7px;font-size:13px;color:var(--muted)}
.dot{width:9px;height:9px;border-radius:50%;background:var(--ok);box-shadow:0 0 0 3px rgba(126,224,195,.18)}
.dot.off{background:var(--danger);box-shadow:0 0 0 3px rgba(255,138,138,.18)}

/* Sekmeler */
.tabs{display:flex;gap:6px;overflow-x:auto;padding-bottom:6px;margin-bottom:10px;scrollbar-width:none}
.tabs::-webkit-scrollbar{display:none}
.tab{cursor:pointer;white-space:nowrap;border:1px solid var(--line);background:transparent;border-radius:var(--r-md);padding:9px 16px;color:var(--muted);font-weight:550;display:flex;gap:8px;align-items:center}
.tab:hover{color:var(--text)}
.tab.on{background:rgba(255,183,94,.13);border-color:rgba(255,183,94,.5);color:var(--text)}
.n{min-width:20px;text-align:center;font-size:12px;padding:0 6px;border-radius:999px;background:rgba(255,255,255,.1)}
.n.hot{background:var(--accent);color:var(--accent-text);font-weight:700}

/* Kartlar */
.card{background:color-mix(in srgb,var(--panel) 92%,transparent);border:1px solid var(--line);border-radius:var(--r-md)}
.list{display:flex;flex-direction:column;gap:10px}
.room,.rep,.ban{padding:14px}
.rh{display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.rh b{font-size:16px}
.pill{font-size:12px;padding:1px 9px;border-radius:999px;background:rgba(255,255,255,.08);color:var(--muted);white-space:nowrap}
.pill.amber{background:rgba(255,183,94,.16);color:var(--accent)}
.pill.red{background:rgba(255,138,138,.14);color:var(--danger)}
.sp{flex:1}
.peer{display:flex;align-items:center;gap:10px;padding:9px 0;border-top:1px solid var(--line);margin-top:9px;flex-wrap:wrap}
.peer+.peer{margin-top:0}
.av{width:34px;height:34px;border-radius:50%;display:grid;place-items:center;font-weight:700;color:#1b1424;flex-shrink:0}
.who{flex:1;min-width:140px}
.who b{display:block;line-height:1.2}
.ip{cursor:pointer;font-size:12px;color:var(--muted);border:0;background:none;padding:0}
.ip:hover{color:var(--accent)}
.acts{display:flex;gap:6px}
.empty{text-align:center;padding:38px 16px;color:var(--muted)}
.empty .big{font-size:34px;margin-bottom:6px}
.bar{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-bottom:12px}
.bar input{flex:1;min-width:200px}
.chip{cursor:pointer;border:1px solid var(--line);background:transparent;border-radius:999px;padding:5px 13px;font-size:13px;color:var(--muted)}
.chip:hover{color:var(--text)}
.chip.on{background:rgba(255,183,94,.16);border-color:rgba(255,183,94,.55);color:var(--text)}
.chips{display:flex;gap:6px;flex-wrap:wrap}

/* Raporlar */
.rep .flow{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin:8px 0 4px}
.rep .flow .arrow{color:var(--muted)}
.rep .txt{white-space:pre-wrap;word-break:break-word;background:rgba(255,255,255,.04);border-radius:var(--r-sm);padding:9px 12px;margin:8px 0}
.rep img{display:block;max-width:240px;max-height:150px;border-radius:var(--r-sm);border:1px solid var(--line);cursor:zoom-in;margin:8px 0}
.rep details{margin-top:8px}
.rep summary{cursor:pointer;color:var(--muted);font-size:12px}
.rep details div{font-size:12px;color:var(--muted);margin-top:4px;word-break:break-word}
.rep .acts{margin-top:10px;flex-wrap:wrap}

/* Duyuru */
.ann{padding:16px;display:flex;flex-direction:column;gap:12px}
.cnt{text-align:right;font-size:12px;color:var(--muted)}

/* Pencere */
#ov{position:fixed;inset:0;background:rgba(8,6,14,.7);display:grid;place-items:center;padding:16px;z-index:50}
.dlg{width:min(440px,100%);max-height:100%;overflow:auto;background:var(--panel);border:1px solid var(--line);border-radius:18px;padding:20px;display:flex;flex-direction:column;gap:14px;box-shadow:0 24px 60px rgba(0,0,0,.55)}
.dlg h3{margin:0;font-family:Georgia,"Times New Roman",serif;font-size:19px}
.dlg label{font-size:13px;color:var(--muted);display:block;margin-bottom:6px}
.dlg .foot{display:flex;gap:8px;justify-content:flex-end}
#ov.img{cursor:zoom-out}#ov.img img{max-width:100%;max-height:100%;border-radius:12px}
#toast{position:fixed;left:50%;bottom:22px;transform:translateX(-50%);background:var(--text);color:#1b1424;padding:10px 18px;border-radius:999px;font-weight:600;font-size:14px;z-index:60;box-shadow:0 10px 30px rgba(0,0,0,.45);max-width:90%}
@media (max-width:560px){.acts{width:100%}.peer .acts .btn{flex:1}.rep img{max-width:100%}}
@media (prefers-reduced-motion:reduce){*{transition:none!important}}
</style>
<body>

<div id="login">
  <form class="card" id="lf">
    <div class="wordmark">Tablysync</div>
    <div class="muted">Yönetici girişi. Parolayı sunucudaki ADMIN_TOKEN ayarından alırsın.</div>
    <div class="pw"><input id="tk" type="password" placeholder="Yönetici parolası" autocomplete="current-password"><button type="button" class="btn sm" id="eye">Göster</button></div>
    <div class="err" id="lerr"></div>
    <button class="btn primary" id="go" type="submit">Giriş yap</button>
  </form>
</div>

<div class="wrap" id="app" hidden>
  <div class="top">
    <span class="wordmark">Tablysync</span><span class="tag">Yönetici</span>
    <span class="sp"></span>
    <span class="live"><span class="dot" id="dot"></span><span id="liveTx">Bağlanıyor…</span></span>
    <button class="btn sm" id="rf" title="Şimdi yenile">Yenile</button>
    <button class="btn sm" id="out">Çıkış</button>
  </div>
  <nav class="tabs" id="tabs"></nav>

  <section id="v-rooms">
    <div class="bar"><input id="q" type="search" placeholder="Kişi adı, IP ya da oda ara"></div>
    <div class="list" id="roomsList"></div>
  </section>

  <section id="v-reports" hidden>
    <div class="bar"><div class="chips" id="repFilter"></div></div>
    <div class="list" id="repList"></div>
  </section>

  <section id="v-bans" hidden>
    <div class="bar"><span class="muted" id="banInfo"></span><span class="sp"></span><button class="btn sm" id="addBan">+ IP adresi yasakla</button></div>
    <div class="list" id="banList"></div>
  </section>

  <section id="v-ann" hidden>
    <div class="card ann">
      <div><b>Herkese duyuru gönder</b><div class="muted">Çevrimiçi olan herkesin ekranında üstte görünür ve sohbete yazılır.</div></div>
      <textarea id="an" maxlength="300" placeholder="Duyuru metni"></textarea>
      <div class="cnt" id="anc">0 / 300</div>
      <div class="chips" id="anTpl"></div>
      <div class="bar" style="margin:0"><span class="muted" id="anWho"></span><span class="sp"></span><button class="btn primary" id="anSend">Gönder</button></div>
    </div>
  </section>
</div>

<div id="ov" hidden></div>
<div id="toast" hidden></div>

<script>
var S={token:sessionStorage.getItem('adm')||'',data:null,tab:'rooms',rf:'all',sig:{},timer:null};
var $=function(i){return document.getElementById(i)};
function add(el,c){if(c==null||c===false)return;if(Array.isArray(c)){c.forEach(function(x){add(el,x)});return}el.appendChild(typeof c==='object'?c:document.createTextNode(String(c)))}
function h(tag,at){var el=document.createElement(tag);if(at){for(var k in at){var v=at[k];if(v==null||v===false)continue;if(k==='class')el.className=v;else if(k==='text')el.textContent=v;else if(k.slice(0,2)==='on')el.addEventListener(k.slice(2),v);else el.setAttribute(k,v===true?'':v)}}for(var i=2;i<arguments.length;i++)add(el,arguments[i]);return el}
function fill(el){el.textContent='';for(var i=1;i<arguments.length;i++)add(el,arguments[i])}

/* ---------- Sunucu ---------- */
function api(o){
  var body=JSON.stringify(Object.assign({token:S.token},o));
  return fetch('/admin/api',{method:'POST',body:body}).then(function(r){return r.json()},function(){throw{net:true}}).then(function(d){if(d.error)throw{err:d.error};return d})
}
function call(o,okMsg){
  return api(o).then(function(d){S.data=d;render();if(okMsg)toast(okMsg);setLive(true)},function(e){fail(e)})
}
function fail(e){
  if(e&&e.net){setLive(false);toast('Sunucuya ulaşılamadı');return}
  if(e&&e.err){showLogin(e.err==='parola'?'Parola yanlış.':e.err==='ADMIN_TOKEN ayarlı değil'?'Sunucuda ADMIN_TOKEN ayarlı değil. Sunucu ayarlarına (Render: Environment) ADMIN_TOKEN ekleyip yeniden başlat.':'Hata: '+e.err);return}
  toast('Bir şeyler ters gitti')
}
function setLive(ok){$('dot').className='dot'+(ok?'':' off');$('liveTx').textContent=ok?(S.data?S.data.online+' kişi çevrimiçi':'Bağlandı'):'Bağlantı yok'}

/* ---------- Giriş / çıkış ---------- */
function showLogin(msg){clearInterval(S.timer);S.timer=null;$('app').hidden=true;$('login').hidden=false;$('lerr').textContent=msg||'';sessionStorage.removeItem('adm');$('tk').focus()}
function enter(){$('login').hidden=true;$('app').hidden=false;clearInterval(S.timer);S.timer=setInterval(function(){if(!document.hidden)poll()},8000)}
function poll(){return api({action:'state'}).then(function(d){S.data=d;render();setLive(true)},function(e){if(e&&e.net)setLive(false);else fail(e)})}
$('lf').onsubmit=function(ev){ev.preventDefault();S.token=$('tk').value;if(!S.token){$('lerr').textContent='Parolayı yaz.';return}
  $('go').disabled=true;
  api({action:'state'}).then(function(d){$('go').disabled=false;sessionStorage.setItem('adm',S.token);S.data=d;enter();render();setLive(true)},function(e){$('go').disabled=false;if(e&&e.net)$('lerr').textContent='Sunucuya ulaşılamadı.';else fail(e)})};
$('eye').onclick=function(){var p=$('tk').type==='password';$('tk').type=p?'text':'password';$('eye').textContent=p?'Gizle':'Göster'};
$('out').onclick=function(){S.token='';S.data=null;$('tk').value='';showLogin('')};
$('rf').onclick=function(){poll().then(function(){toast('Yenilendi')})};
document.addEventListener('visibilitychange',function(){if(!document.hidden&&S.token&&!$('app').hidden)poll()});

/* ---------- Yardımcılar ---------- */
var tt;function toast(m){var t=$('toast');t.textContent=m;t.hidden=false;clearTimeout(tt);tt=setTimeout(function(){t.hidden=true},2600)}
function rel(t){var s=Math.max(0,(Date.now()-t)/1000);if(s<60)return'az önce';if(s<3600)return Math.floor(s/60)+' dk önce';if(s<86400)return Math.floor(s/3600)+' sa önce';return Math.floor(s/86400)+' gün önce'}
function left(t){var s=(t-Date.now())/1000;if(s<=0)return'bitti';if(s<3600)return Math.ceil(s/60)+' dk kaldı';if(s<86400)return Math.ceil(s/3600)+' sa kaldı';return Math.ceil(s/86400)+' gün kaldı'}
function full(t){return new Date(t).toLocaleString('tr-TR')}
function color(s){var n=0;for(var i=0;i<s.length;i++)n=(n*31+s.charCodeAt(i))>>>0;return'hsl('+(n%360)+',62%,72%)'}
function avatar(nick){var n=nick||'?';return h('div',{class:'av',style:'background:'+color(n)},n.trim().charAt(0).toUpperCase()||'?')}
function ipBtn(ip){return h('button',{class:'ip',title:'Kopyalamak için tıkla',onclick:function(){try{navigator.clipboard.writeText(ip).then(function(){toast('IP kopyalandı')},function(){toast(ip)})}catch(e){toast(ip)}}},ip||'IP yok')}
function empty(icon,t,s){return h('div',{class:'card empty'},h('div',{class:'big'},icon),h('div',null,t),s?h('div',{class:'muted'},s):null)}

/* ---------- Pencereler ---------- */
function closeOv(){var o=$('ov');o.hidden=true;o.className='';o.textContent='';document.removeEventListener('keydown',escKey)}
function escKey(e){if(e.key==='Escape')closeOv()}
function dialog(title,body,okText,onOk,danger){
  var o=$('ov');o.className='';o.textContent='';
  var ok=h('button',{class:'btn '+(danger?'danger':'primary'),onclick:function(){if(onOk()!==false)closeOv()}},okText);
  var dlg=h('div',{class:'dlg',onclick:function(e){e.stopPropagation()}},h('h3',null,title),body,h('div',{class:'foot'},h('button',{class:'btn',onclick:closeOv},'Vazgeç'),ok));
  o.appendChild(dlg);o.onclick=closeOv;o.hidden=false;document.addEventListener('keydown',escKey);
  var f=dlg.querySelector('input,textarea');if(f)setTimeout(function(){f.focus()},30);else ok.focus()
}
function pick(opts,def,onchg){var cur=def,box=h('div',{class:'chips'});function paint(){fill(box,opts.map(function(o){return h('button',{type:'button',class:'chip'+(o[0]===cur?' on':''),onclick:function(){cur=o[0];paint();if(onchg)onchg(cur)}},o[1])}))}paint();return{el:box,get:function(){return cur}}}
function reasonField(list){var inp=h('input',{type:'text',maxlength:'100',placeholder:'Sebep yaz ya da aşağıdan seç'});var ch=h('div',{class:'chips',style:'margin-top:8px'},list.map(function(t){return h('button',{type:'button',class:'chip',onclick:function(){inp.value=t}},t)}));return{inp:inp,el:h('div',null,h('label',null,'Sebep (kişiye gösterilir)'),inp,ch)}}
var REASONS=['Rahatsız edici davranış','Uygunsuz içerik','Spam','Kural ihlali'];

function askBan(who){
  var dur=pick([[10,'10 dk'],[60,'1 saat'],[1440,'1 gün'],[10080,'1 hafta'],[0,'Süresiz']],1440);
  var rs=reasonField(REASONS);var ipIn=null;
  var body=h('div',{class:'list',style:'gap:14px'},
    who.manual?h('div',null,h('label',null,'IP adresi'),ipIn=h('input',{type:'text',placeholder:'Örn. 85.100.20.30'})):h('div',{class:'muted'},'Yasaklanacak: ',h('b',{style:'color:var(--text)'},who.nick||'(adsız)'),' · ',who.ip||'IP yok','. Aynı IP adresinden kimse giremez ve şu an bağlıysa odadan atılır.'),
    h('div',null,h('label',null,'Ne kadar süre?'),dur.el),rs.el);
  dialog(who.manual?'IP adresi yasakla':'Yasakla',body,'Yasakla',function(){
    var ip=who.manual?ipIn.value.trim():who.ip;
    if(!ip&&!who.id){toast('IP adresi gerekli');return false}
    call({action:'ban',id:who.id||undefined,ip:ip,minutes:dur.get(),reason:rs.inp.value},'Yasaklandı')
  },true)
}
function askKick(p){
  var rs=reasonField(REASONS);
  dialog('Odadan at',h('div',{class:'list',style:'gap:14px'},h('div',{class:'muted'},h('b',{style:'color:var(--text)'},p.nick||'(adsız)'),' odadan çıkarılır. Yasaklanmaz, isterse tekrar girebilir.'),rs.el),'Odadan at',function(){call({action:'kick',id:p.id,reason:rs.inp.value},'Odadan atıldı')})
}
function askClose(r){
  dialog('Odayı kapat',h('div',{class:'muted'},h('b',{style:'color:var(--text)'},r.name),' odasındaki '+r.peers.length+' kişi odadan çıkarılır.'),'Odayı kapat',function(){call({action:'close-room',id:r.id},'Oda kapatıldı')},true)
}
function askDelReport(r){
  dialog('Raporu sil',h('div',{class:'muted'},'Bu rapor listeden kalıcı olarak silinir.'),'Sil',function(){call({action:'del-report',id:r.id},'Rapor silindi')},true)
}
function showImg(src){var o=$('ov');o.textContent='';o.className='img';o.appendChild(h('img',{src:src}));o.onclick=closeOv;o.hidden=false;document.addEventListener('keydown',escKey)}

/* ---------- Çizim ---------- */
function sigOf(k,v){var s=JSON.stringify(v);if(S.sig[k]===s)return false;S.sig[k]=s;return true}
function render(){
  var d=S.data;if(!d)return;
  setLive(true);
  var reps=d.reports.length;
  document.title=(reps?'('+reps+') ':'')+'Tablysync · Yönetici';
  drawTabs();
  if(sigOf('rooms',[d.rooms,S.q]))drawRooms();
  if(sigOf('reps',[d.reports,S.rf]))drawReports();
  if(sigOf('bans',d.bans))drawBans();
  $('anWho').textContent=d.online+' kişiye gidecek'
}
function drawTabs(){
  var d=S.data,tabs=[['rooms','Odalar',d.rooms.length,false],['reports','Raporlar',d.reports.length,d.reports.length>0],['bans','Yasaklılar',d.bans.length,false],['ann','Duyuru',0,false]];
  var sg=JSON.stringify([tabs,S.tab]);if(S.sig.tabs===sg)return;S.sig.tabs=sg;
  fill($('tabs'),tabs.map(function(t){return h('button',{class:'tab'+(S.tab===t[0]?' on':''),onclick:function(){S.tab=t[0];S.sig.tabs='';showTab()}},t[1],t[2]?h('span',{class:'n'+(t[3]?' hot':'')},t[2]):null)}))
}
function showTab(){['rooms','reports','bans','ann'].forEach(function(k){$('v-'+k).hidden=S.tab!==k});drawTabs()}

function drawRooms(){
  var d=S.data,q=(S.q||'').toLowerCase(),box=$('roomsList');
  var rooms=d.rooms.map(function(r){
    if(!q)return{r:r,peers:r.peers};
    var hit=(r.name||'').toLowerCase().indexOf(q)>=0;
    return{r:r,peers:hit?r.peers:r.peers.filter(function(p){return(p.nick||'').toLowerCase().indexOf(q)>=0||(p.ip||'').indexOf(q)>=0})}
  }).filter(function(x){return!q||x.peers.length||(x.r.name||'').toLowerCase().indexOf(q)>=0});
  if(!rooms.length){fill(box,d.rooms.length?empty('🔍','Aramana uyan kimse yok'):empty('🛋️','Şu an açık oda yok','Biri oda açınca burada görünür.'));return}
  fill(box,rooms.map(function(x){
    var r=x.r;
    return h('div',{class:'card room'},
      h('div',{class:'rh'},h('b',null,r.name||'(adsız oda)'),r.locked?h('span',{class:'pill'},'🔒 şifreli'):null,h('span',{class:'pill'},r.peers.length+(r.max?' / '+r.max:'')+' kişi'),h('span',{class:'muted'},r.id),h('span',{class:'sp'}),h('button',{class:'btn danger sm',onclick:function(){askClose(r)}},'Odayı kapat')),
      x.peers.map(function(p){
        return h('div',{class:'peer'},avatar(p.nick),
          h('div',{class:'who'},h('b',null,p.nick||'(adsız)',p.id===r.owner?h('span',{class:'pill amber',style:'margin-left:6px'},'oda sahibi'):null,p.id===r.streamer?h('span',{class:'pill',style:'margin-left:6px'},'yayında'):null),ipBtn(p.ip)),
          h('div',{class:'acts'},h('button',{class:'btn sm',onclick:function(){askKick(p)}},'Odadan at'),h('button',{class:'btn danger sm',onclick:function(){askBan({id:p.id,ip:p.ip,nick:p.nick})}},'Yasakla')))
      }))
  }))
}

function drawReports(){
  var d=S.data;
  var nu=d.reports.filter(function(r){return r.kind==='user'}).length,nb=d.reports.length-nu;
  fill($('repFilter'),[['all','Hepsi ('+d.reports.length+')'],['user','Kişi şikayeti ('+nu+')'],['bug','Sorun ('+nb+')']].map(function(f){return h('button',{class:'chip'+(S.rf===f[0]?' on':''),onclick:function(){S.rf=f[0];S.sig.reps='';drawReports();S.sig.reps=JSON.stringify([S.data.reports,S.rf])}},f[1])}));
  var list=d.reports.filter(function(r){return S.rf==='all'||r.kind===S.rf});
  if(!list.length){fill($('repList'),empty('📭',d.reports.length?'Bu türde rapor yok':'Henüz rapor yok','Kullanıcılar “Sorun bildir” ya da kişi şikayeti gönderince burada görünür.'));return}
  fill($('repList'),list.map(function(r){
    var isU=r.kind==='user';
    return h('div',{class:'card rep'},
      h('div',{class:'rh'},h('span',{class:'pill '+(isU?'red':'amber')},isU?'Kişi şikayeti':'Sorun'),h('span',{class:'muted',title:full(r.at)},rel(r.at)),r.ctx&&r.ctx.version?h('span',{class:'muted'},'v'+r.ctx.version):null,h('span',{class:'sp'}),r.room?h('span',{class:'pill'},'Oda: '+r.room.name):null),
      h('div',{class:'flow'},h('b',null,r.from.nick||'(adsız)'),ipBtn(r.from.ip),r.target?[h('span',{class:'arrow'},'şikayet etti →'),h('b',{style:'color:var(--danger)'},r.target.nick||'(adsız)'),ipBtn(r.target.ip)]:null),
      r.text?h('div',{class:'txt'},r.text):h('div',{class:'muted'},'Metin yazılmamış'),
      r.img?h('img',{src:r.img,alt:'Ekran görüntüsü',onclick:function(){showImg(r.img)}}):null,
      h('div',{class:'acts'},r.target?h('button',{class:'btn danger sm',onclick:function(){askBan({id:r.target.id,ip:r.target.ip,nick:r.target.nick})}},'Hedefi yasakla'):null,h('button',{class:'btn sm',onclick:function(){askDelReport(r)}},'Sil')),
      r.ctx&&(r.ctx.ua||r.ctx.status||r.ctx.mode)?h('details',null,h('summary',null,'Teknik bilgi'),h('div',null,r.ctx.ua),r.ctx.status?h('div',null,'Durum: '+r.ctx.status):null,r.ctx.mode?h('div',null,'Mod: '+r.ctx.mode):null):null)
  }))
}

function drawBans(){
  var d=S.data;
  $('banInfo').textContent=d.bans.length?d.bans.length+' IP adresi yasaklı':'';
  if(!d.bans.length){fill($('banList'),empty('✅','Yasaklı kimse yok'));return}
  fill($('banList'),d.bans.map(function(b){
    return h('div',{class:'card ban'},h('div',{class:'rh'},ipBtn(b.ip),h('span',{class:'pill '+(b.until?'':'red')},b.until?left(b.until):'süresiz'),b.reason?h('span',{class:'muted'},b.reason):null,h('span',{class:'sp'}),b.at?h('span',{class:'muted',title:full(b.at)},rel(b.at)):null,h('button',{class:'btn sm',onclick:function(){call({action:'unban',ip:b.ip},'Yasak kaldırıldı')}},'Yasağı kaldır')))
  }))
}
$('addBan').onclick=function(){askBan({manual:true})};
$('q').oninput=function(){S.q=this.value;drawRooms()};

/* ---------- Duyuru ---------- */
var TPL=['Sunucu kısa süre içinde yeniden başlatılacak, oda bağlantısı kopabilir.','Yeni sürüm yayınlandı, uygulamayı güncelle.','Lütfen birbirinize saygılı davranın.'];
fill($('anTpl'),TPL.map(function(t){return h('button',{class:'chip',onclick:function(){$('an').value=t;cnt()}},t)}));
function cnt(){$('anc').textContent=$('an').value.length+' / 300'}
$('an').oninput=cnt;
$('anSend').onclick=function(){
  var t=$('an').value.trim();if(!t){toast('Önce duyuru metnini yaz');return}
  var n=S.data?S.data.online:0;
  dialog('Duyuruyu gönder',h('div',null,h('div',{class:'muted'},n+' kişiye gönderilecek:'),h('div',{class:'card',style:'padding:10px 12px;margin-top:8px;white-space:pre-wrap'},t)),'Gönder',function(){call({action:'announce',text:t},'Duyuru gönderildi');$('an').value='';cnt()})
};

/* ---------- Başlangıç ---------- */
if(S.token){api({action:'state'}).then(function(d){S.data=d;enter();render();showTab()},function(e){if(e&&e.net){$('lerr').textContent='Sunucuya ulaşılamadı.';$('tk').value=S.token}else fail(e)})}else{$('tk').focus()}
</script></body></html>`;
// ============ /YÖNETİCİ PANELİ ============

console.log('Sunucu hazır: ws://localhost:' + PORT);

module.exports = wss;
