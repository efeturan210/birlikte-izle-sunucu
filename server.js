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
  if (String(req.url || '').split('?')[0] === '/api/home') return apiHome(req, res);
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
  if (!YT_KEY) return out(503, { error: 'no-key', message: 'Sunucuda YouTube API anahtarı (YT_KEY) ayarlı değil' });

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

  const day = new Date().toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' }); // YouTube kotası Pasifik saatiyle gece yarısı yenilenir
  if (budget.day !== day) budget = { day, used: 0 };
  const cost = q ? 100 : 1;
  if (budget.used + cost > DAILY_BUDGET) return out(429, { error: 'quota', message: 'Bugünlük arama kotası doldu, yarın tekrar dene (link yapıştırmak her zaman çalışır)' });
  budget.used += cost;

  const job = q
    ? ytGet('search', { part: 'snippet', type: 'video', maxResults: '24', q, regionCode: YT_REGION, fields: 'items(id/videoId,snippet(title,channelTitle))' })
    : ytGet('videos', { part: 'snippet', chart: 'mostPopular', maxResults: '24', regionCode: YT_REGION, fields: 'items(id,snippet(title,channelTitle))' });
  job.then(({ status, json }) => {
    if (status !== 200) {
      const e0 = json && json.error;
      if (e0 && ((e0.errors && e0.errors[0] && e0.errors[0].reason === 'quotaExceeded') || e0.status === 'RESOURCE_EXHAUSTED')) {
        budget.used = DAILY_BUDGET; // YouTube "kota doldu" dedi (sunucu uyuyup sayaç sıfırlanmış olabilir): gün değişene kadar sorma
        return out(429, { error: 'quota', message: 'Bugünlük arama kotası doldu, yarın tekrar dene (link yapıştırmak her zaman çalışır)' });
      }
      budget.used -= cost; // başarısız istek kotadan sayılmasın
      const why = e0 && e0.message;
      return out(502, { error: 'api', message: 'YouTube hatası: ' + (why || status) });
    }
    const items = (json.items || []).map((x) => ({
      i: String((q ? x.id && x.id.videoId : x.id) || ''),
      t: decodeEnt(x.snippet && x.snippet.title).slice(0, 100),
      c: decodeEnt(x.snippet && x.snippet.channelTitle).slice(0, 60),
    })).filter((x) => /^[\w-]{11}$/.test(x.i) && x.t);
    if (homeCache.size >= 200) homeCache.delete(homeCache.keys().next().value);
    homeCache.set(key, { at: Date.now(), items });
    out(200, { items });
  }).catch((e) => { budget.used -= cost; out(502, { error: 'api', message: 'YouTube\'a ulaşılamadı: ' + e.message }); });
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
const info = (r) => ({ id: r.id, name: r.name, locked: !!r.hash, count: r.peers.size, max: r.max, thumbAt: r.thumb && !r.hash ? r.thumb.at : 0 });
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
  const r = rooms.get(ws.room);
  ws.room = null;
  if (!r) return;
  r.peers.delete(ws);
  if (sb && sb.host === ws) { sb = null; r.peers.forEach((p) => say(p, { type: 'sb-state', on: false })); } // tarayıcıyı çalıştıran çıktı
  if (r.thumb && r.thumb.by === ws.id) r.thumb = null; // yayıncı çıkınca ön izleme de kalkar
  r.allowed.delete(ws.id);
  if (r.rc === ws.id) { r.rc = null; sendRc(r); } // kontrol eden çıktı
  if (r.streamer === ws.id) { r.streamer = null; r.streamerNick = ''; sendStreamer(r); } // yayıncı çıkınca yayın hakkı boşalır
  if (r.owner === ws.id && r.peers.size) { r.owner = [...r.peers][0].id; sendPerms(r); } // oda sahibi çıkarsa sıradaki devralır
  r.peers.forEach((p) => say(p, { type: 'left', id: ws.id }));
  if (!r.peers.size) { if (sb && sb.room === r.id) { sb = null; wss.emit('sb-close'); } rooms.delete(r.id); }
  broadcastList();
}

// Canlılık kontrolü: Cloudflare tüneli ve bazı ağlar sessiz kalan bağlantıyı ~100 sn sonra keser.
// Düzenli ping bağlantıyı açık tutar (kimse sunucudan atılmaz).
const heartbeat = setInterval(() => {
  wss.clients.forEach((c) => {
    try { c.ping(); } catch {} // sadece canlı tut; yanıt vermeyeni atma
  });
}, 25000);
wss.on('close', () => clearInterval(heartbeat));

wss.on('connection', (ws) => {
  ws.id = crypto.randomBytes(4).toString('hex');
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', (raw, isBinary) => {
    if (isBinary && ws.hf) { const hr = rooms.get(ws.room); if (hr) hr.peers.forEach((p) => { if (p !== ws && p.readyState === 1 && p.bufferedAmount < 1500000) p.send(raw, { binary: true }); }); return; } // ortak anasayfa ekran görüntüsü kareleri
    if (isBinary) { // uzaktaki ev sahibinin gönderdiği sunucu tarayıcısı kareleri: odadakilere aktar
      if (sb && sb.host === ws) { const rr = rooms.get(sb.room); if (rr) rr.peers.forEach((p) => { if (p !== ws && p.readyState === 1 && p.bufferedAmount < 1500000) p.send(raw, { binary: true }); }); }
      return;
    }
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (raw.length > SMALL && m.type !== 'profile') return;

    ws.alive = true;
    if (m.type === 'ping') return say(ws, { type: 'pong' }); // istemci canlılık sinyali

    // Profil: sunucuda tutulur (sonradan girenlere gider) ve odadakilere iletilir
    if (m.type === 'profile') {
      ws.profile = cleanProfile(m);
      const pr = rooms.get(ws.room);
      if (pr) pr.peers.forEach((p) => p !== ws && say(p, { type: 'profile', id: ws.id, profile: ws.profile }));
      return;
    }

    // Oda açarken ya da katılırken verilen ad; boşsa "Misafir"
    if (m.type === 'create' || m.type === 'join') ws.nick = String(m.nick || '').trim().slice(0, 20) || 'Misafir';

    if (m.type === 'list') return say(ws, { type: 'rooms', rooms: roomList() });

    // Lobideki biri bir odanın ön izlemesini ister (şifreli odalara verilmez)
    if (m.type === 'thumb-get') {
      const tr = rooms.get(String(m.room));
      if (tr && !tr.hash && tr.thumb) say(ws, { type: 'thumb', room: tr.id, at: tr.thumb.at, ago: Date.now() - tr.thumb.at, img: tr.thumb.img });
      return;
    }

    if (m.type === 'create') {
      if (ws.room) return;
      const name = String(m.name || '').trim().slice(0, 30) || 'İsimsiz oda';
      const password = String(m.password || '').slice(0, 50);
      const max = Math.min(Math.max(parseInt(m.max, 10) || 2, 2), MAX_ROOM);
      const r = {
        id: crypto.randomBytes(4).toString('hex'),
        name,
        max,
        hash: password ? hash(password) : null, // boşsa şifresiz oda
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
      const r = rooms.get(String(m.room));
      if (!r) return say(ws, { type: 'error', reason: 'yok' });
      if (r.peers.size >= r.max) return say(ws, { type: 'error', reason: 'dolu' });
      if (r.hash && !crypto.timingSafeEqual(hash(m.password || ''), r.hash)) {
        return say(ws, { type: 'error', reason: 'sifre' });
      }
      return enter(ws, r);
    }

    if (m.type === 'leave') return leave(ws);

    const r = rooms.get(ws.room);
    if (!r) return;

    // Sunucu tarayıcısı: açma / kapama izinli kişilerden, fare-klavye olayları odadaki herkesten
    if (m.type === 'home-ev') { if (!canControl(r, ws) || !m.ev || typeof m.ev !== 'object') return; r.peers.forEach((p) => { if (p.hf && p !== ws) say(p, { type: 'home-ev', ev: m.ev }); }); return; } // karşıdan tıklama / kaydırma, yayın yapana gider
    if (m.type === 'home-stream') { ws.hf = !!m.on && canControl(r, ws); return; }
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
    // İzni olmayanlar gezme/yayın yönetimi olaylarını gönderemez (sadece reklam bildirimi serbest)
    if (m.type === 'sync' && m.kind !== 'ad' && m.kind !== 'ask' && !canControl(r, ws)) return;
    // Gezme / birlikte izleme ile yayın aynı anda açılamaz: aynı anda tek iş yapılır
    if (m.type === 'sync' && m.kind === 'mode') {
      if (m.mode === 'browser') {
        if (r.streamer && [...r.peers].some((p) => p.id === r.streamer)) return say(ws, { type: 'browse-denied', by: r.streamerNick || 'Başka biri' });
        r.browsing = true;
      } else r.browsing = false;
    }
    if (m.type === 'chat') { m.text = String(m.text || '').slice(0, 500); m.nick = ws.nick; m.id = ws.id; }
    r.peers.forEach((p) => p !== ws && say(p, m));
  });

  ws.on('close', () => leave(ws));
});

console.log('Sunucu hazır: ws://localhost:' + PORT);

module.exports = wss;
