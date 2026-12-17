// Robofutbol serveri, internet versiyasi. Kutubxona kerak emas: faqat Node.js.
// Har bir katta ekran o'z xonasini ochadi (4 xonali kod), telefonlar shu kod bilan kiradi.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 8123;
const PAGES = { '/': 'index.html', '/pult': 'pult.html', '/oyin': 'oyin.html' };
const MAX_ROOMS = 500, MAX_PLAYERS = 12, MAX_VIEWERS = 16;

const server = http.createServer((req, res) => {
  if (req.url === '/musiqa.mp3') {
    return fs.readFile(path.join(__dirname, 'public', 'musiqa.mp3'), (err, data) => {
      if (err) { res.writeHead(404); return res.end('404'); }
      res.writeHead(200, { 'Content-Type': 'audio/mpeg', 'Content-Length': data.length, 'Cache-Control': 'public, max-age=86400' });
      res.end(data);
    });
  }
  const file = PAGES[req.url.split('?')[0]];
  if (!file) { res.writeHead(404); return res.end('404'); }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(fs.readFileSync(path.join(__dirname, 'public', file)));
});

function frame(text) {
  const data = Buffer.from(text);
  let head;
  if (data.length < 126) head = Buffer.from([0x81, data.length]);
  else {
    head = Buffer.alloc(4);
    head[0] = 0x81; head[1] = 126; head.writeUInt16BE(data.length, 2);
  }
  return Buffer.concat([head, data]);
}
const send = (sock, obj) => {
  if (sock && !sock.destroyed && sock.writable && obj !== undefined) sock.write(frame(JSON.stringify(obj)));
};
const bye = (sock, obj) => { sock.end(frame(JSON.stringify(obj))); setTimeout(() => sock.destroy(), 1000); };

let nextId = 1;
const rooms = new Map();   // kod -> { key, host, players: Map, seen }

server.on('upgrade', (req, sock) => {
  sock.on('error', () => {});
  let url;
  try { url = new URL(req.url, 'http://x'); } catch { return sock.destroy(); }
  const wsKey = req.headers['sec-websocket-key'];
  const code = url.searchParams.get('room') || '';
  if (!wsKey || url.pathname !== '/ws' || !/^\d{4}$/.test(code)) return sock.destroy();
  const isHost = url.searchParams.get('role') === 'host';
  const key = url.searchParams.get('key') || '';
  const isView = url.searchParams.get('role') === 'view';   // telefonda maydonni ko'ruvchi

  const accept = crypto.createHash('sha1').update(wsKey + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  sock.setNoDelay(true);
  sock.alive = Date.now();

  let room = rooms.get(code), id = 0;
  if (isHost) {
    if (key.length < 16) return sock.destroy();
    if (room && room.key !== key) return bye(sock, { t: 'taken' });   // kod boshqa sinfniki
    if (!room) {
      if (rooms.size >= MAX_ROOMS) return sock.destroy();
      rooms.set(code, room = { key, host: null, players: new Map(), viewers: new Set(), seen: Date.now() });
    }
    if (room.host) bye(room.host, { t: 'replaced' });
    room.host = sock;
    for (const pid of room.players.keys()) send(sock, { t: 'join', id: pid });
    send(sock, { t: 'viewers', n: room.viewers.size });
  } else if (isView) {
    if (!room) return bye(sock, { t: 'noroom' });
    if (room.viewers.size >= MAX_VIEWERS) return bye(sock, { t: 'full' });
    room.viewers.add(sock);
    send(room.host, { t: 'viewers', n: room.viewers.size });
  } else {
    if (!room) return bye(sock, { t: 'noroom' });
    if (room.players.size >= MAX_PLAYERS) return bye(sock, { t: 'full' });
    id = nextId++;
    room.players.set(id, sock);
    send(sock, { t: 'id', id });
    send(room.host, { t: 'join', id });
  }

  let buf = Buffer.alloc(0);
  sock.on('data', chunk => {
    buf = Buffer.concat([buf, chunk]);
    if (buf.length > 256 * 1024) return sock.destroy();
    while (buf.length >= 2) {
      const op = buf[0] & 15;
      let len = buf[1] & 127, off = 2;
      if (len === 126) { if (buf.length < 4) return; len = buf.readUInt16BE(2); off = 4; }
      else if (len === 127) return sock.destroy();
      if (!(buf[1] & 128)) return sock.destroy();
      if (buf.length < off + 4 + len) return;
      const mask = buf.subarray(off, off + 4);
      const body = Buffer.from(buf.subarray(off + 4, off + 4 + len));
      for (let i = 0; i < len; i++) body[i] ^= mask[i & 3];
      buf = buf.subarray(off + 4 + len);
      if (op === 8) return sock.destroy();
      if (op !== 1) continue;
      let m; try { m = JSON.parse(body); } catch { continue; }
      if (!m || typeof m !== 'object') continue;
      sock.alive = Date.now();
      if (isHost) {
        if (room.host !== sock) return;
        if (m.msg && m.msg.t === 'state') room.voice = !!m.msg.voice;
        if (m.to === 'view') { for (const v of room.viewers) send(v, m.msg); }
        else if (m.to) send(room.players.get(m.to), m.msg);
        else for (const p of room.players.values()) send(p, m.msg);
      } else if (isView) {
        continue;
      } else if (m.t === 'rtc') {
        // ovozli suhbat: telefonlar bir-birini topadi, faqat shu xonada va o'qituvchi yoqqan bo'lsa
        if (room.voice && room.host) send(room.players.get(m.to), { t: 'rtc', from: id, d: m.d });
      } else if (['hello', 'take', 'in', 'ping', 'talk'].includes(m.t)) {
        send(room.host, { ...m, id });
      }
    }
  });
  sock.on('close', () => {
    if (isHost) { if (room.host === sock) { room.host = null; room.seen = Date.now(); } }
    else if (isView) { room.viewers.delete(sock); send(room.host, { t: 'viewers', n: room.viewers.size }); }
    else { room.players.delete(id); send(room.host, { t: 'leave', id }); }
  });
});

setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) {
    // telefon o'chib qolsa, o'rni bo'shasin
    for (const p of [...room.players.values(), ...room.viewers]) if (now - p.alive > 10000) p.destroy();
    // katta ekran 2 daqiqa qaytmasa, xona yopiladi
    if (!room.host && now - room.seen > 120000) {
      for (const p of [...room.players.values(), ...room.viewers]) p.destroy();
      rooms.delete(code);
    }
  }
}, 2000);

server.listen(PORT, () => console.log('Robofutbol ishga tushdi: http://localhost:' + PORT));
