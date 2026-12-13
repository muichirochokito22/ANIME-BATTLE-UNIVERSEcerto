/* Servidor do Anime Battle Universe
 * - Serve o jogo (index.html) e o multiplayer (WebSocket) no mesmo endereço.
 * - Salas de 4 letras: um cria, o outro entra; o servidor repassa as jogadas entre os dois.
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const GAME_FILE = path.join(__dirname, 'index.html');

/* ---------- limites ---------- */
const MAX_PAYLOAD = 16 * 1024;     // tamanho máximo de uma mensagem
const MAX_ROOMS = 1000;            // salas ao mesmo tempo
const MAX_CONN_PER_IP = 12;        // conexões por IP
const MAX_MSG_PER_SEC = 40;        // mensagens por segundo por conexão
const ROOM_WAIT_MS = 15 * 60e3;    // sala sem convidado expira em 15 min
const RELAY = new Set(['hello', 'go', 'mv', 'tf', 'hp', 'ko', 'quit']); // únicas mensagens repassadas

/* ---------- o jogo (HTML) ---------- */
let html = null, gz = null;
try { html = fs.readFileSync(GAME_FILE); gz = zlib.gzipSync(html, { level: 6 }); }
catch (e) { console.log('index.html não encontrado: o servidor só terá o multiplayer.'); }

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/health') { res.writeHead(200, { 'content-type': 'text/plain' }); return res.end('ok'); }
  if (url === '/' || url === '/index.html') {
    if (!html) { res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' }); return res.end('Servidor do Anime Battle Universe no ar.'); }
    const h = { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache', 'vary': 'accept-encoding' };
    if (/\bgzip\b/.test(req.headers['accept-encoding'] || '')) {
      h['content-encoding'] = 'gzip'; h['content-length'] = gz.length; res.writeHead(200, h); return res.end(gz);
    }
    h['content-length'] = html.length; res.writeHead(200, h); return res.end(html);
  }
  res.writeHead(404, { 'content-type': 'text/plain' }); res.end('404');
});

/* ---------- multiplayer ---------- */
const wss = new WebSocketServer({ server, maxPayload: MAX_PAYLOAD });
const rooms = new Map();           // código -> { host, guest, created }
const perIp = new Map();           // ip -> conexões abertas
const LETTERS = 'ABCDEFGHJKLMNPQRSTUVWXYZ';

function newCode() {
  for (let n = 0; n < 50; n++) {
    let c = ''; for (let i = 0; i < 4; i++) c += LETTERS[Math.floor(Math.random() * LETTERS.length)];
    if (!rooms.has(c)) return c;
  }
  return null;
}
function send(ws, obj) { if (ws && ws.readyState === 1) ws.send(typeof obj === 'string' ? obj : JSON.stringify(obj)); }

function leave(ws) {
  const code = ws.room; if (!code) return;
  const r = rooms.get(code); ws.room = null;
  if (!r) return;
  const peer = r.host === ws ? r.guest : r.host;
  rooms.delete(code);
  if (peer) { peer.room = null; send(peer, { t: 'peer_left' }); }
}

wss.on('connection', (ws, req) => {
  const fwd = (req.headers['x-forwarded-for'] || '').split(',')[0].trim();
  const ip = fwd || req.socket.remoteAddress || '?';
  const n = (perIp.get(ip) || 0) + 1;
  if (n > MAX_CONN_PER_IP) { ws.close(1013, 'muitas conexões'); return; }
  perIp.set(ip, n);

  ws.isAlive = true; ws.room = null; ws.stamp = Date.now(); ws.count = 0;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (data) => {
    const now = Date.now();
    if (now - ws.stamp >= 1000) { ws.stamp = now; ws.count = 0; }
    if (++ws.count > MAX_MSG_PER_SEC * 3) { ws.close(1008, 'mensagens demais'); return; }
    if (ws.count > MAX_MSG_PER_SEC) return;

    const raw = data.toString();
    let m; try { m = JSON.parse(raw); } catch (_) { return; }
    if (!m || typeof m.t !== 'string') return;

    if (m.t === 'ping') return send(ws, { t: 'pong' });

    if (m.t === 'create') {
      leave(ws);
      if (rooms.size >= MAX_ROOMS) return send(ws, { t: 'error', msg: 'Servidor cheio. Tente de novo em instantes.' });
      const code = newCode(); if (!code) return send(ws, { t: 'error', msg: 'Não deu para criar a sala.' });
      rooms.set(code, { host: ws, guest: null, created: now });
      ws.room = code;
      return send(ws, { t: 'room', code });
    }

    if (m.t === 'join') {
      const code = String(m.code || '').trim().toUpperCase().slice(0, 4);
      const r = rooms.get(code);
      if (!r) return send(ws, { t: 'error', msg: 'Sala não encontrada. Confira o código.' });
      if (r.guest || r.host === ws) return send(ws, { t: 'error', msg: 'Essa sala já está cheia.' });
      leave(ws);
      r.guest = ws; ws.room = code;
      send(r.host, { t: 'paired', host: true });
      send(ws, { t: 'paired', host: false });
      return;
    }

    if (RELAY.has(m.t) && ws.room) {
      const r = rooms.get(ws.room);
      if (r && r.guest) send(r.host === ws ? r.guest : r.host, raw);
    }
  });

  ws.on('close', () => {
    const left = (perIp.get(ip) || 1) - 1;
    if (left <= 0) perIp.delete(ip); else perIp.set(ip, left);
    leave(ws);
  });
  ws.on('error', () => {});
});

/* mantém as conexões vivas (o Render derruba conexões paradas) e limpa salas velhas */
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false; try { ws.ping(); } catch (_) {}
  });
  const now = Date.now();
  rooms.forEach((r, code) => {
    if (!r.guest && now - r.created > ROOM_WAIT_MS) {
      rooms.delete(code); if (r.host) { r.host.room = null; send(r.host, { t: 'error', msg: 'A sala expirou. Crie outra.' }); }
    }
  });
}, 25000);

server.listen(PORT, () => console.log('Anime Battle Universe no ar na porta ' + PORT));
