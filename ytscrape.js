// YouTube sayfasından (anasayfa / arama) video listesini API anahtarı olmadan çıkarır.
// Sayfanın içindeki "ytInitialData" verisi okunur. Hem uygulama (main.js) hem sunucu (server.js) kullanır.

const HEADERS = {
  'Accept-Language': 'tr-TR,tr;q=0.9,en;q=0.8',
  'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36',
  Cookie: 'SOCS=CAI; CONSENT=YES+1', // çerez onay sayfasına düşmesin
};

// q boşsa anasayfa; "pop" ise bu haftanın videoları; diğerleri arama
function urlFor(q) {
  if (!q) return 'https://www.youtube.com/?hl=tr&gl=TR';
  if (q === 'pop') return 'https://www.youtube.com/results?search_query=t%C3%BCrkiye&sp=EgQIAxAB&hl=tr&gl=TR'; // bu hafta, sadece video
  return 'https://www.youtube.com/results?search_query=' + encodeURIComponent(q) + '&sp=EgIQAQ%253D%253D&hl=tr&gl=TR';
}

function extractJson(html) {
  const m = /(?:var\s+ytInitialData|window\["ytInitialData"\])\s*=\s*\{/.exec(html);
  if (!m) return null;
  const start = m.index + m[0].length - 1;
  let depth = 0, inStr = false, esc = false;
  for (let i = start; i < html.length; i++) {
    const c = html[i];
    if (inStr) { if (esc) esc = false; else if (c === '\\') esc = true; else if (c === '"') inStr = false; continue; }
    if (c === '"') inStr = true;
    else if (c === '{') depth++;
    else if (c === '}' && --depth === 0) { try { return JSON.parse(html.slice(start, i + 1)); } catch { return null; } }
  }
  return null;
}

const txt = (o) => (!o ? '' : typeof o === 'string' ? o : o.simpleText || o.content || (Array.isArray(o.runs) ? o.runs.map((r) => r.text).join('') : ''));

function parse(html) {
  const data = extractJson(String(html || ''));
  if (!data) return [];
  const out = [], seen = new Set();
  const add = (i, t, c) => {
    if (!/^[\w-]{11}$/.test(i || '') || seen.has(i) || !t) return;
    seen.add(i); out.push({ i, t: String(t).slice(0, 100), c: String(c || '').slice(0, 60) });
  };
  const walk = (o, depth) => {
    if (!o || typeof o !== 'object' || depth > 40 || out.length >= 60) return;
    if (Array.isArray(o)) { o.forEach((x) => walk(x, depth + 1)); return; }
    if (o.reelShelfRenderer || o.shortsLockupViewModel || o.reelItemRenderer) return; // Shorts'u atla
    const v = o.videoRenderer || o.gridVideoRenderer || o.compactVideoRenderer;
    if (v) { add(v.videoId, txt(v.title), txt(v.ownerText || v.longBylineText || v.shortBylineText)); return; }
    const l = o.lockupViewModel; // YouTube'un yeni kart biçimi
    if (l && l.contentType === 'LOCKUP_CONTENT_TYPE_VIDEO') {
      const md = l.metadata && l.metadata.lockupMetadataViewModel;
      let ch = '';
      try { ch = txt(md.metadata.contentMetadataViewModel.metadataRows[0].metadataParts[0].text); } catch {}
      add(l.contentId, md && txt(md.title), ch);
      return;
    }
    for (const k in o) walk(o[k], depth + 1);
  };
  walk(data, 0);
  return out;
}

module.exports = { HEADERS, urlFor, parse };
