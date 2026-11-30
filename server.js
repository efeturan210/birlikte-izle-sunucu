const { WebSocketServer } = require('ws');
const crypto = require('crypto');

const wss = new WebSocketServer({ port: process.env.PORT || 3000, maxPayload: 3 * 1024 * 1024 }); // sadece profil mesajı büyük olabilir (GIF); diğerleri aşağıda 64 KB ile sınırlı
// Düz tarayıcı / izleme isteklerine "ok" döner (ücretsiz sunucuyu uyutmamak için dışarıdan düzenli ping atılabilir)
try {
  wss._server.removeAllListeners('request');
  wss._server.on('request', (req, res) => { res.writeHead(200, { 'Content-Type': 'text/plain' }); res.end('ok'); });
} catch {}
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
const sendStreamer = (r) => r.peers.forEach((p) => say(p, { type: 'streamer', ...streamerOf(r) }));
const canControl = (r, ws) => ws.id === r.owner || r.all || r.allowed.has(ws.id);
const info = (r) => ({ id: r.id, name: r.name, locked: !!r.hash, count: r.peers.size, max: r.max, thumbAt: r.thumb && !r.hash ? r.thumb.at : 0 });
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
  broadcastList();
}

function leave(ws) {
  const r = rooms.get(ws.room);
  ws.room = null;
  if (!r) return;
  r.peers.delete(ws);
  if (r.thumb && r.thumb.by === ws.id) r.thumb = null; // yayıncı çıkınca ön izleme de kalkar
  r.allowed.delete(ws.id);
  if (r.streamer === ws.id) { r.streamer = null; r.streamerNick = ''; sendStreamer(r); } // yayıncı çıkınca yayın hakkı boşalır
  if (r.owner === ws.id && r.peers.size) { r.owner = [...r.peers][0].id; sendPerms(r); } // oda sahibi çıkarsa sıradaki devralır
  r.peers.forEach((p) => say(p, { type: 'left', id: ws.id }));
  if (!r.peers.size) rooms.delete(r.id);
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
  ws.on('message', (raw) => {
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
    if (m.type === 'sync' && m.kind !== 'ad' && !canControl(r, ws)) return;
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

// Ücretsiz barındırmada (Render) uyumasın diye kendi adresine düzenli istek atar.
// Render adresi RENDER_EXTERNAL_URL olarak kendisi verir; başka yerde SELF_URL ile elle verebilirsin.
// Adres yoksa (kendi bilgisayarında çalışırken) hiçbir şey yapmaz.
const SELF_URL = process.env.SELF_URL || process.env.RENDER_EXTERNAL_URL;
if (SELF_URL) {
  const lib = SELF_URL.startsWith('https') ? require('https') : require('http');
  const every = Number(process.env.SELF_PING_MS) || 10 * 60 * 1000; // Render 15 dk hareketsizlikte uyutur
  const ping = () => {
    const req = lib.get(SELF_URL, (res) => res.resume());
    req.on('error', () => {});
    req.setTimeout(15000, () => req.destroy());
  };
  setInterval(ping, every).unref();
  console.log('Kendi kendine ping açık: ' + SELF_URL + ' (' + Math.round(every / 60000) + ' dk\'da bir)');
}

console.log('Sunucu hazır: ws://localhost:' + (process.env.PORT || 3000));

module.exports = wss;
