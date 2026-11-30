const { WebSocketServer } = require('ws');
const crypto = require('crypto');

const http = require('http');
const https = require('https');
const PORT = process.env.PORT || 3000;
// Düz HTTP isteğine "ok" döner (tarayıcıdan açınca sunucunun hazır olduğunu görmek için); /admin yönetici panelidir; WebSocket aynı portta çalışır
const httpServer = http.createServer((req, res) => handleHttp(req, res));
const wss = new WebSocketServer({ server: httpServer, maxPayload: 3 * 1024 * 1024 }); // sadece profil mesajı büyük olabilir (GIF); diğerleri aşağıda 64 KB ile sınırlı
httpServer.on('listening', () => wss.emit('listening')); // uygulama (main.js) bu olayları bekliyor
httpServer.on('error', (e) => wss.emit('error', e));
httpServer.listen(PORT);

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


// ===================== YÖNETİCİ PANELİ =====================
// Panel: https://<sunucu-adresi>/admin  (şifre: ADMIN_PASSWORD ortam değişkeni; tanımlı değilse panel kapalıdır)
const fs = require('fs');
const os = require('os');
const path = require('path');
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || '';
const ADMIN_HTML = "<!doctype html>\n<html lang=\"tr\">\n<head>\n<meta charset=\"utf-8\">\n<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n<meta name=\"robots\" content=\"noindex,nofollow\">\n<title>Birlikte İzle · Yönetici</title>\n<style>\n  :root { --bg:#1e2135; --panel:#282c47; --line:#3c4268; --text:#ecebf5; --muted:#9a9dbd; --accent:#7ee0c3; --accent-text:#12352b; --red:#ff6b6b; --warn:#ffd166; }\n  * { box-sizing: border-box; }\n  html, body { margin: 0; background: var(--bg); color: var(--text); font: 14px system-ui, \"Segoe UI\", sans-serif; }\n  body { padding: 16px; max-width: 1100px; margin: 0 auto; }\n  h1 { font-size: 20px; margin: 0; }\n  h2 { font-size: 16px; margin: 0 0 10px; }\n  button { background: var(--accent); color: var(--accent-text); border: 0; border-radius: 8px; padding: 8px 12px; font: inherit; font-weight: 600; cursor: pointer; }\n  button.secondary { background: var(--line); color: var(--text); }\n  button.danger { background: var(--red); color: #3a0d0d; }\n  button.small { padding: 4px 9px; font-size: 12px; }\n  button:disabled { opacity: .5; cursor: not-allowed; }\n  input, select, textarea { background: var(--bg); color: var(--text); border: 1px solid var(--line); border-radius: 8px; padding: 8px 10px; font: inherit; width: 100%; }\n  textarea { resize: vertical; min-height: 70px; }\n  label { display: block; color: var(--muted); font-size: 12px; margin: 10px 0 4px; }\n  .muted { color: var(--muted); }\n  .box { background: var(--panel); border: 1px solid var(--line); border-radius: 12px; padding: 14px; margin-bottom: 14px; }\n  .top { display: flex; align-items: center; justify-content: space-between; gap: 10px; margin-bottom: 14px; flex-wrap: wrap; }\n  .stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(130px, 1fr)); gap: 10px; margin-bottom: 14px; }\n  .stat { background: var(--panel); border: 1px solid var(--line); border-radius: 12px; padding: 12px; }\n  .stat b { display: block; font-size: 22px; }\n  .stat span { color: var(--muted); font-size: 12px; }\n  .tabs { display: flex; gap: 6px; margin-bottom: 14px; flex-wrap: wrap; }\n  .tabs button { background: var(--panel); color: var(--text); border: 1px solid var(--line); }\n  .tabs button.on { background: var(--accent); color: var(--accent-text); border-color: var(--accent); }\n  .badge { display: inline-block; padding: 1px 8px; border-radius: 10px; font-size: 11px; font-weight: 600; background: var(--line); }\n  .badge.bug { background: #4a6cf7; color: #fff; }\n  .badge.user { background: var(--warn); color: #3b2c00; }\n  .badge.new { background: var(--red); color: #3a0d0d; }\n  .badge.resolved { background: var(--accent); color: var(--accent-text); }\n  .row { display: flex; align-items: center; gap: 10px; padding: 10px; border-top: 1px solid var(--line); flex-wrap: wrap; }\n  .row:first-child { border-top: 0; }\n  .row.click { cursor: pointer; }\n  .row.click:hover { background: rgba(255,255,255,.04); }\n  .grow { flex: 1; min-width: 160px; }\n  .row .t { font-weight: 600; }\n  .ellipsis { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }\n  .peers { display: flex; flex-direction: column; gap: 4px; margin: 8px 0 0 10px; }\n  .peer { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }\n  #login { max-width: 360px; margin: 12vh auto 0; }\n  #err { color: var(--red); min-height: 18px; margin-top: 8px; }\n  .modal { position: fixed; inset: 0; background: rgba(10,11,20,.75); display: grid; place-items: center; padding: 14px; z-index: 50; overflow: auto; }\n  .modal[hidden] { display: none; }\n  .dlg { background: var(--panel); border: 1px solid var(--line); border-radius: 12px; padding: 16px; width: min(720px, 100%); max-height: 94vh; overflow: auto; }\n  .dlg .head { display: flex; justify-content: space-between; align-items: center; gap: 10px; margin-bottom: 10px; }\n  .kv { display: grid; grid-template-columns: 110px 1fr; gap: 4px 10px; margin: 8px 0; }\n  .kv div:nth-child(odd) { color: var(--muted); }\n  .kv div { overflow-wrap: anywhere; }\n  .txt { background: var(--bg); border: 1px solid var(--line); border-radius: 8px; padding: 10px; white-space: pre-wrap; overflow-wrap: anywhere; }\n  .shot { max-width: 100%; border-radius: 8px; border: 1px solid var(--line); margin-top: 8px; cursor: zoom-in; }\n  .chatlog { background: var(--bg); border: 1px solid var(--line); border-radius: 8px; padding: 8px; max-height: 180px; overflow: auto; font-size: 13px; }\n  .actions { display: flex; gap: 8px; flex-wrap: wrap; margin-top: 12px; }\n  .hint { font-size: 12px; color: var(--muted); margin-top: 6px; }\n  [hidden] { display: none !important; }\n</style>\n</head>\n<body>\n\n<div id=\"login\" class=\"box\" hidden>\n  <h1>Yönetici girişi</h1>\n  <label for=\"pw\">Şifre</label>\n  <input type=\"password\" id=\"pw\" autocomplete=\"current-password\">\n  <div id=\"err\"></div>\n  <div class=\"actions\"><button id=\"loginBtn\">Giriş yap</button></div>\n</div>\n\n<div id=\"app\" hidden>\n  <div class=\"top\">\n    <h1>Birlikte İzle · Yönetici</h1>\n    <div><span class=\"muted\" id=\"upd\"></span> <button class=\"secondary small\" id=\"logout\">Çıkış</button></div>\n  </div>\n  <div class=\"stats\" id=\"stats\"></div>\n  <div class=\"tabs\" id=\"tabs\">\n    <button data-t=\"reports\" class=\"on\">Raporlar <span id=\"repCount\"></span></button>\n    <button data-t=\"rooms\">Odalar</button>\n    <button data-t=\"bans\">Yasaklar</button>\n    <button data-t=\"announce\">Duyuru</button>\n  </div>\n  <div id=\"p-reports\" class=\"box\"></div>\n  <div id=\"p-rooms\" class=\"box\" hidden></div>\n  <div id=\"p-bans\" class=\"box\" hidden></div>\n  <div id=\"p-announce\" class=\"box\" hidden>\n    <h2>Duyuru gönder</h2>\n    <label for=\"annTo\">Kime</label>\n    <select id=\"annTo\"></select>\n    <label for=\"annTxt\">Mesaj (en fazla 300 karakter)</label>\n    <textarea id=\"annTxt\" maxlength=\"300\"></textarea>\n    <div class=\"actions\"><button id=\"annSend\">Gönder</button></div>\n    <div class=\"hint\" id=\"annRes\"></div>\n  </div>\n</div>\n\n<div class=\"modal\" id=\"repModal\" hidden><div class=\"dlg\" id=\"repDlg\"></div></div>\n<div class=\"modal\" id=\"banModal\" hidden><div class=\"dlg\" id=\"banDlg\" style=\"width:min(460px,100%)\"></div></div>\n<div class=\"modal\" id=\"imgModal\" hidden><img id=\"bigImg\" style=\"max-width:100%;max-height:96vh;border-radius:8px\" alt=\"\"></div>\n\n<script>\n(function () {\n  var $ = function (s) { return document.querySelector(s); };\n  var token = '';\n  try { token = sessionStorage.getItem('bi_admin') || ''; } catch (e) {}\n  var data = null, lastJson = '', tab = 'reports', timer = 0, repFilter = 'open';\n\n  function h(tag, attrs) {\n    var e = document.createElement(tag);\n    attrs = attrs || {};\n    Object.keys(attrs).forEach(function (k) {\n      if (k === 'class') e.className = attrs[k];\n      else if (k === 'text') e.textContent = attrs[k];\n      else if (k.indexOf('on') === 0) e[k] = attrs[k];\n      else e.setAttribute(k, attrs[k]);\n    });\n    for (var i = 2; i < arguments.length; i++) {\n      var c = arguments[i];\n      if (c == null || c === false) continue;\n      if (Array.isArray(c)) c.forEach(function (x) { if (x != null) e.append(x); });\n      else e.append(c);\n    }\n    return e;\n  }\n  var when = function (t) { return new Date(t).toLocaleString('tr-TR'); };\n  var ago = function (ms) {\n    var s = Math.floor(ms / 1000), d = Math.floor(s / 86400), hh = Math.floor((s % 86400) / 3600), m = Math.floor((s % 3600) / 60);\n    return (d ? d + ' g ' : '') + (hh ? hh + ' sa ' : '') + m + ' dk';\n  };\n\n  function api(path, body) {\n    return fetch('/admin/api/' + path, {\n      method: body ? 'POST' : 'GET',\n      headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + token },\n      body: body ? JSON.stringify(body) : undefined,\n    }).then(function (r) {\n      if (r.status === 401) { showLogin(); throw new Error('401'); }\n      return r.json();\n    });\n  }\n\n  function showLogin(msg) {\n    token = ''; clearInterval(timer);\n    try { sessionStorage.removeItem('bi_admin'); } catch (e) {}\n    $('#app').hidden = true; $('#login').hidden = false;\n    $('#err').textContent = msg || '';\n    $('#pw').focus();\n  }\n  function doLogin() {\n    $('#err').textContent = '';\n    fetch('/admin/api/login', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ password: $('#pw').value }) })\n      .then(function (r) { return r.json().then(function (j) { return { s: r.status, j: j }; }); })\n      .then(function (x) {\n        if (x.s === 200 && x.j.token) {\n          token = x.j.token;\n          try { sessionStorage.setItem('bi_admin', token); } catch (e) {}\n          $('#pw').value = ''; start();\n        } else $('#err').textContent = x.s === 429 ? 'Çok fazla yanlış deneme. Biraz bekle.' : 'Şifre yanlış';\n      })\n      .catch(function () { $('#err').textContent = 'Sunucuya ulaşılamadı (uyuyor olabilir, biraz bekleyip tekrar dene)'; });\n  }\n  $('#loginBtn').onclick = doLogin;\n  $('#pw').onkeydown = function (e) { if (e.key === 'Enter') doLogin(); };\n  $('#logout').onclick = function () { api('logout', {}).catch(function () {}); showLogin(); };\n\n  function start() {\n    $('#login').hidden = true; $('#app').hidden = false;\n    refresh();\n    clearInterval(timer);\n    timer = setInterval(refresh, 5000);\n  }\n  function refresh() {\n    return api('state').then(function (d) {\n      var j = JSON.stringify(d);\n      $('#upd').textContent = 'Güncellendi: ' + new Date().toLocaleTimeString('tr-TR');\n      if (j === lastJson) return;\n      lastJson = j; data = d; render();\n    }).catch(function () {});\n  }\n\n  function render() {\n    var s = data.stats;\n    var cards = [\n      ['Bağlı kişi', s.clients], ['Açık oda', s.rooms], ['Odalardaki kişi', s.inRooms],\n      ['Yeni rapor', s.newReports], ['Yasaklı', s.bans], ['Çalışma süresi', ago(s.uptime)], ['Bellek', s.mem + ' MB'],\n    ];\n    var st = $('#stats'); st.textContent = '';\n    cards.forEach(function (c) { st.append(h('div', { class: 'stat' }, h('b', { text: String(c[1]) }), h('span', { text: c[0] }))); });\n    $('#repCount').textContent = s.newReports ? '(' + s.newReports + ')' : '';\n    renderReports(); renderRooms(); renderBans(); renderAnnTargets();\n  }\n\n  $('#tabs').onclick = function (e) {\n    var t = e.target.closest('button'); if (!t) return;\n    tab = t.dataset.t;\n    document.querySelectorAll('#tabs button').forEach(function (b) { b.classList.toggle('on', b === t); });\n    ['reports', 'rooms', 'bans', 'announce'].forEach(function (k) { $('#p-' + k).hidden = k !== tab; });\n  };\n\n  // ---- Raporlar ----\n  function renderReports() {\n    var box = $('#p-reports'); box.textContent = '';\n    var sel = h('select', { style: 'width:auto' },\n      h('option', { value: 'open', text: 'Çözülmemiş' }), h('option', { value: 'all', text: 'Hepsi' }));\n    sel.value = repFilter;\n    sel.onchange = function () { repFilter = sel.value; renderReports(); };\n    box.append(h('div', { class: 'top', style: 'margin-bottom:6px' }, h('h2', { text: 'Raporlar', style: 'margin:0' }), sel));\n    var list = data.reports.filter(function (r) { return repFilter === 'all' || r.status !== 'resolved'; });\n    if (!list.length) { box.append(h('div', { class: 'muted', text: 'Rapor yok.' })); return; }\n    list.forEach(function (r) {\n      box.append(h('div', { class: 'row click', onclick: function () { openReport(r.id); } },\n        h('span', { class: 'badge ' + r.kind, text: r.kind === 'user' ? 'Şikayet' : 'Hata' }),\n        r.status === 'new' ? h('span', { class: 'badge new', text: 'yeni' }) : h('span', { class: 'badge ' + r.status, text: r.status === 'resolved' ? 'çözüldü' : 'görüldü' }),\n        h('div', { class: 'grow' },\n          h('div', { class: 't ellipsis', text: (r.kind === 'user' && r.target ? r.target + ' hakkında: ' : '') + (r.text || '(yazı yok)') }),\n          h('div', { class: 'muted ellipsis', text: 'Gönderen: ' + r.from + (r.room ? ' · Oda: ' + r.room : '') + (r.hasImg ? ' · 📷 ekran görüntüsü' : '') })),\n        h('span', { class: 'muted', text: when(r.at) })));\n    });\n  }\n\n  function kv(pairs) {\n    var d = h('div', { class: 'kv' });\n    pairs.forEach(function (p) { if (p[1] == null || p[1] === '') return; d.append(h('div', { text: p[0] }), h('div', { text: String(p[1]) })); });\n    return d;\n  }\n\n  function openReport(id) {\n    api('report?id=' + encodeURIComponent(id)).then(function (r) {\n      if (!r || !r.id) return;\n      var dlg = $('#repDlg'); dlg.textContent = '';\n      var close = function () { $('#repModal').hidden = true; };\n      dlg.append(h('div', { class: 'head' },\n        h('h2', { text: (r.kind === 'user' ? 'Kullanıcı şikayeti' : 'Hata bildirimi'), style: 'margin:0' }),\n        h('button', { class: 'secondary small', text: 'Kapat', onclick: close })));\n      dlg.append(kv([\n        ['Zaman', when(r.at)],\n        ['Gönderen', r.from.nick + ' (kimlik ' + r.from.id + ', IP ' + r.from.ip + ')'],\n        ['Şikayet edilen', r.target ? r.target.nick + ' (kimlik ' + r.target.id + ', IP ' + r.target.ip + ')' : (r.kind === 'user' ? 'seçilmemiş / çıkmış' : '')],\n        ['Oda', r.room ? r.room.name + ' (' + r.room.id + ')' : 'Lobi'],\n        ['Sürüm', r.ctx.version], ['Durum satırı', r.ctx.status], ['Mod', r.ctx.mode], ['Cihaz', r.ctx.ua],\n      ]));\n      dlg.append(h('label', { text: 'Ne için bildirildi' }), h('div', { class: 'txt', text: r.text || '(yazı yok)' }));\n      if (r.img) {\n        dlg.append(h('label', { text: 'Ekran görüntüsü (büyütmek için tıkla)' }));\n        var im = h('img', { class: 'shot', alt: 'ekran görüntüsü' });\n        im.src = r.img;\n        im.onclick = function () { $('#bigImg').src = r.img; $('#imgModal').hidden = false; };\n        dlg.append(im);\n      }\n      if (r.chat && r.chat.length) {\n        dlg.append(h('label', { text: 'Odadaki son sohbet mesajları (rapor anında)' }));\n        var c = h('div', { class: 'chatlog' });\n        r.chat.forEach(function (m) { c.append(h('div', { text: new Date(m.t).toLocaleTimeString('tr-TR') + '  ' + m.nick + ': ' + m.text })); });\n        dlg.append(c);\n        c.scrollTop = c.scrollHeight;\n      }\n      var act = h('div', { class: 'actions' });\n      var done = function () { $('#repModal').hidden = true; lastJson = ''; refresh(); };\n      if (r.status !== 'resolved') act.append(h('button', { text: 'Çözüldü', onclick: function () { api('report-status', { id: r.id, status: 'resolved' }).then(done); } }));\n      else act.append(h('button', { class: 'secondary', text: 'Yeniden aç', onclick: function () { api('report-status', { id: r.id, status: 'seen' }).then(done); } }));\n      if (r.target) {\n        act.append(h('button', { class: 'secondary', text: 'Şikayet edileni odadan at', onclick: function () { api('kick', { id: r.target.id }).then(function () { alert('İşlem gönderildi'); }); } }));\n        act.append(h('button', { class: 'danger', text: 'Şikayet edileni yasakla…', onclick: function () { askBan({ ip: r.target.ip, nick: r.target.nick, label: r.target.nick }); } }));\n      }\n      act.append(h('button', { class: 'secondary', text: 'Sil', onclick: function () { if (confirm('Bu rapor silinsin mi?')) api('report-delete', { id: r.id }).then(done); } }));\n      dlg.append(act);\n      $('#repModal').hidden = false;\n      if (r.status === 'new') api('report-status', { id: r.id, status: 'seen' }).then(function () { lastJson = ''; refresh(); });\n    });\n  }\n\n  // ---- Odalar ----\n  function renderRooms() {\n    var box = $('#p-rooms'); box.textContent = '';\n    box.append(h('h2', { text: 'Açık odalar' }));\n    if (!data.rooms.length) { box.append(h('div', { class: 'muted', text: 'Şu an açık oda yok.' })); return; }\n    data.rooms.forEach(function (r) {\n      var row = h('div', { class: 'row', style: 'align-items:flex-start' },\n        h('div', { class: 'grow' },\n          h('div', { class: 't', text: r.name + (r.locked ? ' 🔒' : '') }),\n          h('div', { class: 'muted', text: r.peers.length + '/' + r.max + ' kişi' + (r.streamer ? ' · yayın var' : '') + (r.browsing ? ' · birlikte geziyor' : '') + ' · kimlik ' + r.id }),\n          h('div', { class: 'peers' }, r.peers.map(function (p) {\n            return h('div', { class: 'peer' },\n              h('span', { text: p.nick + (p.owner ? ' (oda sahibi)' : '') }),\n              h('span', { class: 'muted', text: p.ip }),\n              h('button', { class: 'secondary small', text: 'At', onclick: function () { if (confirm(p.nick + ' odadan atılsın mı?')) api('kick', { id: p.id }).then(function () { lastJson = ''; refresh(); }); } }),\n              h('button', { class: 'danger small', text: 'Yasakla…', onclick: function () { askBan({ ip: p.ip, nick: p.nick, label: p.nick }); } }));\n          }))),\n        h('button', { class: 'danger small', text: 'Odayı kapat', onclick: function () { if (confirm('\"' + r.name + '\" odası kapatılsın mı? İçindekiler lobiye atılır.')) api('room-close', { id: r.id }).then(function () { lastJson = ''; refresh(); }); } }));\n      box.append(row);\n    });\n  }\n\n  // ---- Yasaklar ----\n  function renderBans() {\n    var box = $('#p-bans'); box.textContent = '';\n    box.append(h('h2', { text: 'Yasaklılar' }));\n    if (!data.bans.length) { box.append(h('div', { class: 'muted', text: 'Yasaklı yok.' })); return; }\n    data.bans.forEach(function (b) {\n      box.append(h('div', { class: 'row' },\n        h('div', { class: 'grow' },\n          h('div', { class: 't', text: (b.nick ? 'Ad: ' + b.nick : '') + (b.nick && b.ip ? ' · ' : '') + (b.ip ? 'IP: ' + b.ip : '') }),\n          h('div', { class: 'muted', text: (b.reason || 'sebep yazılmamış') + ' · ' + (b.until ? 'bitiş: ' + when(b.until) : 'süresiz') + ' · ' + when(b.at) })),\n        h('button', { class: 'secondary small', text: 'Yasağı kaldır', onclick: function () { api('unban', { id: b.id }).then(function () { lastJson = ''; refresh(); }); } })));\n    });\n  }\n\n  function askBan(def) {\n    var dlg = $('#banDlg'); dlg.textContent = '';\n    var ip = h('input', { type: 'checkbox' }), nk = h('input', { type: 'checkbox' });\n    ip.checked = !!def.ip; nk.checked = false;\n    var dur = h('select', null,\n      h('option', { value: '60', text: '1 saat' }), h('option', { value: '1440', text: '1 gün' }),\n      h('option', { value: '10080', text: '7 gün' }), h('option', { value: '0', text: 'Süresiz' }));\n    dur.value = '1440';\n    var why = h('input', { type: 'text', maxlength: '120', placeholder: 'Sebep (isteğe bağlı)' });\n    var close = function () { $('#banModal').hidden = true; };\n    dlg.append(h('div', { class: 'head' }, h('h2', { text: def.label + ' yasaklansın mı?', style: 'margin:0' }), h('button', { class: 'secondary small', text: 'Vazgeç', onclick: close })));\n    if (def.ip) dlg.append(h('label', { style: 'display:flex;gap:8px;align-items:center;color:var(--text)' }, ip, 'IP adresine göre (' + def.ip + ')'));\n    dlg.append(h('label', { style: 'display:flex;gap:8px;align-items:center;color:var(--text)' }, nk, 'Takma ada göre (' + def.nick + ')'));\n    dlg.append(h('div', { class: 'hint', text: 'Aynı internet bağlantısını paylaşan başka kişiler de IP yasağından etkilenebilir. Takma ad yasağı kolay atlatılır; ikisini birlikte seçmek en etkilisi.' }));\n    dlg.append(h('label', { text: 'Süre' }), dur, h('label', { text: 'Sebep' }), why);\n    dlg.append(h('div', { class: 'actions' }, h('button', { class: 'danger', text: 'Yasakla', onclick: function () {\n      if (!ip.checked && !nk.checked) { alert('En az birini seç'); return; }\n      api('ban', { ip: ip.checked ? def.ip : '', nick: nk.checked ? def.nick : '', minutes: Number(dur.value), reason: why.value }).then(function () { close(); $('#repModal').hidden = true; lastJson = ''; refresh(); });\n    } })));\n    $('#banModal').hidden = false;\n  }\n\n  // ---- Duyuru ----\n  function renderAnnTargets() {\n    var sel = $('#annTo'), cur = sel.value;\n    sel.textContent = '';\n    sel.append(h('option', { value: '', text: 'Herkese (bağlı tüm kullanıcılar)' }));\n    data.rooms.forEach(function (r) { sel.append(h('option', { value: r.id, text: 'Sadece oda: ' + r.name })); });\n    sel.value = cur;\n  }\n  $('#annSend').onclick = function () {\n    var t = $('#annTxt').value.trim();\n    if (!t) return;\n    api('announce', { text: t, room: $('#annTo').value || null }).then(function (r) {\n      $('#annRes').textContent = 'Gönderildi (' + (r.sent || 0) + ' kişiye)';\n      $('#annTxt').value = '';\n    });\n  };\n\n  // modallar\n  ['repModal', 'banModal', 'imgModal'].forEach(function (id) {\n    $('#' + id).onclick = function (e) { if (e.target === $('#' + id)) $('#' + id).hidden = true; };\n  });\n  document.onkeydown = function (e) { if (e.key === 'Escape') ['imgModal', 'banModal', 'repModal'].some(function (id) { if (!$('#' + id).hidden) { $('#' + id).hidden = true; return true; } }); };\n\n  if (token) start(); else showLogin();\n})();\n</script>\n</body>\n</html>\n";
// Yasaklar ve raporlar bu dosyaya yazılır. Render ücretsiz planında dosya sistemi geçicidir: sunucu yeniden yüklenince / yeniden başlayınca silinir.
const DATA_FILE = process.env.DATA_FILE || path.join(os.tmpdir(), 'birlikte-izle-veri.json');
const startedAt = Date.now();
const MAX_REPORTS = 100;       // en fazla bu kadar rapor tutulur (en eskisi silinir)
const REPORT_IMG_MAX = 700000; // ekran görüntüsü (veri adresi) en fazla bu kadar karakter

const bans = new Map(); // id -> { id, ip, nick, until (0 = süresiz), reason, at }
let reports = [];       // en yeni başta
try {
  const d = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
  (d.bans || []).forEach((b) => b && b.id && bans.set(b.id, b));
  if (Array.isArray(d.reports)) reports = d.reports.slice(0, MAX_REPORTS);
} catch {}
let saveT = null;
function save() {
  clearTimeout(saveT);
  saveT = setTimeout(() => {
    try {
      fs.writeFileSync(DATA_FILE + '.tmp', JSON.stringify({ bans: [...bans.values()], reports }));
      fs.renameSync(DATA_FILE + '.tmp', DATA_FILE);
    } catch (e) { console.error('Veri kaydedilemedi:', e.message); }
  }, 3000);
}

const clip = (v, n) => String(v == null ? '' : v).slice(0, n);
const rid = () => crypto.randomBytes(5).toString('hex');
// Gerçek istemci adresi: Cloudflare / Render vekili başlıkları, yoksa doğrudan bağlantı
function clientIp(req) {
  const h = (req && req.headers) || {};
  const ip = String(h['cf-connecting-ip'] || String(h['x-forwarded-for'] || '').split(',')[0] || (req && req.socket && req.socket.remoteAddress) || '').trim();
  return ip.replace(/^::ffff:/, '').slice(0, 64);
}
const wsById = (id) => [...wss.clients].find((c) => c.id === id);

function isBanned(ip, nick) {
  const n = String(nick || '').trim().toLowerCase();
  const now = Date.now();
  let hit = null;
  for (const [id, b] of bans) {
    if (b.until && b.until <= now) { bans.delete(id); save(); continue; }
    if ((b.ip && ip && b.ip === ip) || (b.nick && n && b.nick === n)) hit = b;
  }
  return hit;
}
function banHit(ws) {
  const b = isBanned(ws.ip, ws.nick);
  say(ws, { type: 'banned', reason: b ? b.reason : '', until: b ? b.until : 0 });
  setTimeout(() => { try { ws.close(); } catch {} }, 150);
}
function addBan({ ip, nick, minutes, reason }) {
  const b = { id: rid(), ip: clip(ip, 64), nick: clip(nick, 20).trim().toLowerCase(), until: minutes > 0 ? Date.now() + minutes * 60000 : 0, reason: clip(reason, 120), at: Date.now() };
  bans.set(b.id, b);
  save();
  // şu an bağlı olan eşleşenleri hemen at
  wss.clients.forEach((c) => {
    if ((b.ip && c.ip === b.ip) || (b.nick && String(c.nick || '').trim().toLowerCase() === b.nick)) banHit(c);
  });
  return b;
}
function kickFromRoom(ws, reason) {
  if (!ws.room) return false;
  leave(ws);
  say(ws, { type: 'kicked', reason: clip(reason, 120) });
  return true;
}
function closeRoom(r) {
  [...r.peers].forEach((p) => { say(p, { type: 'room-closed' }); leave(p); });
}

// Kullanıcıdan gelen hata bildirimi / şikayet
function handleReport(ws, m) {
  const now = Date.now();
  if (now - (ws.lastReport || 0) < 30000) return say(ws, { type: 'report-denied', reason: 'sik' });
  const text = clip(m.text, 1000).trim();
  const img = typeof m.img === 'string' && m.img.length <= REPORT_IMG_MAX && IMG_RE.test(m.img) ? m.img : null;
  if (!text && !img) return say(ws, { type: 'report-denied', reason: 'bos' });
  ws.lastReport = now;
  const r = rooms.get(ws.room);
  const kind = m.kind === 'user' ? 'user' : 'bug';
  let target = null;
  if (kind === 'user' && r && m.targetId) {
    const p = [...r.peers].find((x) => x.id === String(m.targetId));
    if (p) target = { id: p.id, nick: p.nick || 'Misafir', ip: p.ip || '' };
  }
  const c = m.ctx && typeof m.ctx === 'object' ? m.ctx : {};
  reports.unshift({
    id: rid(), at: now, kind, text,
    from: { id: ws.id, nick: ws.nick || 'Misafir', ip: ws.ip || '' },
    room: r ? { id: r.id, name: r.name } : null,
    target,
    chat: r ? r.chat.slice(-30) : [],
    img,
    ctx: { version: clip(c.version, 20), ua: clip(c.ua, 200), status: clip(c.status, 160), mode: clip(c.mode, 20) },
    status: 'new',
  });
  if (reports.length > MAX_REPORTS) reports.length = MAX_REPORTS;
  save();
  say(ws, { type: 'report-ok' });
}

// ---- HTTP: /admin sayfası ve /admin/api/* ----
const SEC = { 'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff', 'Referrer-Policy': 'no-referrer' };
function json(res, code, obj) {
  res.writeHead(code, Object.assign({ 'Content-Type': 'application/json; charset=utf-8' }, SEC));
  res.end(JSON.stringify(obj));
}
function readBody(req, max = 16384) {
  return new Promise((resolve) => {
    let n = 0; const chunks = [];
    req.on('data', (c) => { n += c.length; if (n > max) { resolve(null); req.destroy(); } else chunks.push(c); });
    req.on('end', () => { try { resolve(JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}')); } catch { resolve(null); } });
    req.on('error', () => resolve(null));
  });
}
const sessions = new Map(); // oturum anahtarı -> bitiş zamanı (12 saat)
const fails = new Map();    // ip -> { n, until }
let globalFails = [];       // son 10 dk'daki tüm yanlış denemeler (adres taklidiyle kaçmayı önlemek için)

function handleHttp(req, res) {
  const p = (req.url || '/').split('?')[0];
  if (p === '/admin' || p === '/admin/') {
    if (!ADMIN_PASSWORD) { res.writeHead(404, { 'Content-Type': 'text/plain' }); return res.end('yok'); }
    res.writeHead(200, Object.assign({
      'Content-Type': 'text/html; charset=utf-8',
      'Content-Security-Policy': "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data:; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
      'X-Frame-Options': 'DENY',
    }, SEC));
    return res.end(ADMIN_HTML);
  }
  if (p.startsWith('/admin/api/')) return adminApi(req, res, p.slice(11)).catch(() => json(res, 500, { error: 'hata' }));
  if (p === '/' || p === '/healthz') { res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' }); return res.end('ok'); }
  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('yok');
}

async function adminApi(req, res, name) {
  if (!ADMIN_PASSWORD) return json(res, 404, { error: 'kapali' });
  const url = new URL(req.url, 'http://x');
  const now = Date.now();

  if (name === 'login') {
    if (req.method !== 'POST') return json(res, 405, {});
    const ip = clientIp(req);
    globalFails = globalFails.filter((t) => now - t < 600000);
    const f = fails.get(ip);
    if ((f && f.until > now) || globalFails.length >= 30) return json(res, 429, { error: 'bekle' });
    const b = await readBody(req);
    const ok = !!b && typeof b.password === 'string' && crypto.timingSafeEqual(hash(b.password), hash(ADMIN_PASSWORD));
    if (!ok) {
      globalFails.push(now);
      const n = ((f && f.n) || 0) + 1;
      fails.set(ip, n >= 5 ? { n: 0, until: now + 15 * 60000 } : { n, until: 0 });
      await new Promise((r) => setTimeout(r, 600)); // deneme-yanılmayı yavaşlat
      return json(res, 401, { error: 'sifre' });
    }
    fails.delete(ip);
    for (const [k, exp] of sessions) if (exp < now) sessions.delete(k);
    const token = crypto.randomBytes(24).toString('hex');
    sessions.set(token, now + 12 * 3600000);
    return json(res, 200, { token });
  }

  const tok = String(req.headers.authorization || '').replace(/^Bearer /, '');
  const exp = sessions.get(tok);
  if (!exp || exp < now) { sessions.delete(tok); return json(res, 401, { error: 'giris' }); }

  if (name === 'logout') { sessions.delete(tok); return json(res, 200, { ok: true }); }

  if (name === 'state' && req.method === 'GET') {
    let inRooms = 0;
    const roomsOut = [...rooms.values()].map((r) => {
      inRooms += r.peers.size;
      return {
        id: r.id, name: r.name, locked: !!r.hash, max: r.max, browsing: !!r.browsing,
        streamer: !!(r.streamer && [...r.peers].some((p) => p.id === r.streamer)),
        peers: [...r.peers].map((p) => ({ id: p.id, nick: p.nick || 'Misafir', ip: p.ip || '', owner: p.id === r.owner })),
      };
    });
    return json(res, 200, {
      stats: {
        uptime: now - startedAt, clients: wss.clients.size, rooms: rooms.size, inRooms,
        newReports: reports.filter((x) => x.status === 'new').length, bans: bans.size,
        mem: Math.round(process.memoryUsage().rss / 1048576),
      },
      rooms: roomsOut,
      bans: [...bans.values()].sort((a, b) => b.at - a.at),
      reports: reports.map((x) => ({
        id: x.id, at: x.at, kind: x.kind, text: clip(x.text, 160), from: x.from.nick,
        target: x.target ? x.target.nick : '', room: x.room ? x.room.name : '', hasImg: !!x.img, status: x.status,
      })),
    });
  }

  if (name === 'report' && req.method === 'GET') {
    const r = reports.find((x) => x.id === url.searchParams.get('id'));
    return r ? json(res, 200, r) : json(res, 404, { error: 'yok' });
  }

  if (req.method !== 'POST') return json(res, 405, {});
  const b = await readBody(req);
  if (!b) return json(res, 400, { error: 'gecersiz' });

  if (name === 'kick') {
    const w = wsById(String(b.id || ''));
    return json(res, 200, { ok: !!(w && kickFromRoom(w, b.reason)) });
  }
  if (name === 'room-close') {
    const r = rooms.get(String(b.id || ''));
    if (r) closeRoom(r);
    return json(res, 200, { ok: !!r });
  }
  if (name === 'ban') {
    const ip = clip(b.ip, 64), nick = clip(b.nick, 20).trim();
    if (!ip && !nick) return json(res, 400, { error: 'bos' });
    const minutes = Math.min(Math.max(Number(b.minutes) || 0, 0), 525600);
    return json(res, 200, { ok: true, ban: addBan({ ip, nick, minutes, reason: b.reason }) });
  }
  if (name === 'unban') {
    const ok = bans.delete(String(b.id || ''));
    if (ok) save();
    return json(res, 200, { ok });
  }
  if (name === 'announce') {
    const text = clip(b.text, 300).trim();
    if (!text) return json(res, 400, { error: 'bos' });
    let sent = 0;
    const msg = { type: 'announce', text, at: now };
    if (b.room) {
      const r = rooms.get(String(b.room));
      if (r) r.peers.forEach((p) => { say(p, msg); sent++; });
    } else wss.clients.forEach((c) => { if (c.readyState === 1) { say(c, msg); sent++; } });
    return json(res, 200, { ok: true, sent });
  }
  if (name === 'report-status') {
    const r = reports.find((x) => x.id === b.id);
    if (!r || !['new', 'seen', 'resolved'].includes(b.status)) return json(res, 400, { error: 'gecersiz' });
    r.status = b.status; save();
    return json(res, 200, { ok: true });
  }
  if (name === 'report-delete') {
    const i = reports.findIndex((x) => x.id === b.id);
    if (i >= 0) { reports.splice(i, 1); save(); }
    return json(res, 200, { ok: i >= 0 });
  }
  return json(res, 404, { error: 'yok' });
}
// ===================== /YÖNETİCİ PANELİ =====================

wss.on('connection', (ws, req) => {
  ws.id = crypto.randomBytes(4).toString('hex');
  ws.ip = clientIp(req);
  if (isBanned(ws.ip, '')) { banHit(ws); return; }
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (raw.length > SMALL && m.type !== 'profile' && m.type !== 'report') return;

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
    if (m.type === 'create' || m.type === 'join') {
      ws.nick = String(m.nick || '').trim().slice(0, 20) || 'Misafir';
      if (isBanned(ws.ip, ws.nick)) return banHit(ws);
    }

    if (m.type === 'list') return say(ws, { type: 'rooms', rooms: roomList() });

    // Hata bildirimi / kullanıcı şikayeti (ekran görüntüsü olabilir)
    if (m.type === 'report') return handleReport(ws, m);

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
        chat: [], // son 30 sohbet mesajı: sadece biri rapor gönderirse yöneticiye eklenir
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
    if (m.type === 'chat') {
      m.text = String(m.text || '').slice(0, 500); m.nick = ws.nick; m.id = ws.id;
      r.chat.push({ nick: ws.nick, text: m.text, t: Date.now() });
      if (r.chat.length > 30) r.chat.shift();
    }
    r.peers.forEach((p) => p !== ws && say(p, m));
  });

  ws.on('close', () => leave(ws));
});

console.log('Sunucu hazır: ws://localhost:' + PORT);

module.exports = wss;
