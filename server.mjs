// Wildvale • node server.mjs (Node 22+, no packages)
// One process serves the game and its private four-player rooms. The first
// player simulates the world, so rooms have no persistent server-side state.
import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { createHash, randomBytes } from 'node:crypto';
import { isUtf8 } from 'node:buffer';

const port = Number(process.env.PORT ?? 8080);
const host = process.env.HOST || '0.0.0.0';
// Optional second origin for a client hosted on GitHub Pages. Browser
// origins never include the repository path or a trailing slash.
const gameOrigin = process.env.GAME_ORIGIN;
if (gameOrigin !== undefined && !/^https:\/\/[a-z0-9](?:[a-z0-9-]{0,37}[a-z0-9])?\.github\.io$/.test(gameOrigin)) {
  throw new Error('GAME_ORIGIN must be an exact HTTPS origin like https://username.github.io');
}
const game = new URL('./index.html', import.meta.url);
const rooms = new Map(), clients = new Set();
const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const KiB = 1024;
const hostRate = 4096 * KiB, guestRate = 256 * KiB;
const server = createServer({ headersTimeout: 10000, requestTimeout: 15000 }, async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  res.setHeader('Referrer-Policy', 'no-referrer');
  res.setHeader('X-Content-Type-Options', 'nosniff');
  if (!['GET', 'HEAD'].includes(req.method)) return res.writeHead(405, { Allow: 'GET, HEAD' }).end();
  const path = req.url.split('?', 1)[0];
  if (path === '/health') return res.writeHead(200, { 'Content-Type': 'application/json' }).end('{"ok":true}');
  if (path !== '/' && path !== '/index.html') return res.writeHead(404).end();
  try {
    const body = await readFile(game);
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Content-Length': body.length });
    res.end(body);
  } catch {
    res.writeHead(500).end('Game unavailable');
  }
});

// Server-to-client WebSocket frames. Do not retain snapshots for a slow
// receiver indefinitely. A player who falls too far behind can rejoin.
function frame(op, body) {
  const n = body.length, start = n < 126 ? 2 : n < 65536 ? 4 : 10;
  const bytes = Buffer.allocUnsafe(start + n);
  bytes[0] = 128 | op;
  bytes[1] = start === 2 ? n : start === 4 ? 126 : 127;
  if (start === 4) bytes.writeUInt16BE(n, 2);
  if (start === 10) bytes.writeBigUInt64BE(BigInt(n), 2);
  body.copy(bytes, start);
  return bytes;
}
function send(peer, bytes) {
  const { socket } = peer;
  if (peer.done || !socket.writable) return;
  if (socket.writableLength + bytes.length > 4 * 1024 * KiB) return socket.destroy();
  socket.write(bytes);
}
function packet(obj) {
  return frame(1, Buffer.from(JSON.stringify(obj)));
}
function leave(peer) {
  if (peer.done) return;
  peer.done = true;
  clients.delete(peer);
  const { room, id } = peer;
  if (!room) return;
  room.members.delete(id);
  if (id === 1) {
    rooms.delete(room.code);
    for (const guest of room.members.values()) {
      send(guest, packet({ t: 'closed' }));
      close(guest, 1000);
    }
  } else if (room.members.has(1)) {
    for (const other of room.members.values()) send(other, packet({ t: 'left', id }));
  }
}
function close(peer, code, message) {
  if (peer.done) return;
  if (message) send(peer, packet({ t: 'error', message }));
  leave(peer);
  const status = Buffer.alloc(2);
  status.writeUInt16BE(code);
  peer.socket.end(frame(8, status));
  setTimeout(() => peer.socket.destroy(), 2000).unref();
}

function enter(peer, msg) {
  const name = typeof msg.name === 'string' ? msg.name.replace(/[\p{Cc}\p{Cf}]/gu, '').trim() : '';
  if (!name || [...name].length > 16) return close(peer, 1008, 'Введи имя длиной от 1 до 16 символов.');
  let room;
  if (msg.t === 'create') {
    let code;
    do { code = Array.from(randomBytes(6), b => alphabet[b & 31]).join(''); } while (rooms.has(code));
    room = { code, members: new Map() };
    rooms.set(code, room);
  } else if (msg.t === 'join') {
    room = rooms.get(typeof msg.code === 'string' ? msg.code.trim().toUpperCase() : '');
    if (!room) return close(peer, 1008, 'Комната не найдена. Проверь код и попробуй снова.');
    if (room.members.size >= 4) return close(peer, 1008, 'В комнате уже четыре игрока.');
  } else return close(peer, 1008, 'Сначала создай комнату или введи её код.');

  const id = [1, 2, 3, 4].find(n => !room.members.has(n));
  Object.assign(peer, { room, id, name, rate: id === 1 ? hostRate : guestRate });
  peer.bytes = peer.rate * 2;
  room.members.set(id, peer);
  const players = Array.from(room.members.values(), p => ({ id: p.id, name: p.name }));
  send(peer, packet({ t: 'room', id, code: room.code, players }));
  for (const other of room.members.values()) {
    if (other !== peer) send(other, packet({ t: 'joined', id, name }));
  }
}
function message(peer, body) {
  if (!isUtf8(body)) return close(peer, 1007);
  try {
    const msg = JSON.parse(body);
    if (!msg || typeof msg !== 'object' || Array.isArray(msg)) return close(peer, 1008);
    if (!peer.room) return enter(peer, msg);
    if (msg.t !== 'send' || !msg.data || typeof msg.data !== 'object' || Array.isArray(msg.data)) {
      return close(peer, 1008);
    }
    // Never trust a client-supplied sender ID. Guests cannot impersonate the
    // host, send data to each other or address members of another room.
    const out = packet({ t: 'data', from: peer.id, data: msg.data });
    const to = peer.id === 1 ? msg.to : 1;
    for (const other of peer.room.members.values()) {
      if (other !== peer && (to === undefined || other.id === to)) send(other, out);
    }
  } catch {
    close(peer, 1007, 'Не удалось прочитать сообщение игры.');
  }
}

// Token buckets cover control frames and fragments as well as messages.
function allowed(peer, bytes) {
  const now = Date.now(), dt = Math.max(0, now - peer.last) / 1000;
  const rate = peer.rate;
  peer.last = now;
  peer.frames = Math.min(320, peer.frames + dt * 160) - 1;
  peer.bytes = Math.min(rate * 2, peer.bytes + dt * rate) - bytes;
  return peer.frames >= 0 && peer.bytes >= 0;
}

// Read each frame in three exact-length steps. TCP may split any of these
// across reads. Fragmented text can also contain interleaved ping/pong frames.
function receive(peer, head) {
  const { socket } = peer;
  let header, mask, length, total = 0, parts = [];
  if (head.length) socket.unshift(head);
  socket.on('readable', () => {
    while (!peer.done) {
      header ??= socket.read(2);
      if (!header || header.length !== 2) return;
      const op = header[0] & 15, fin = header[0] & 128, n = header[1] & 127;
      if (!mask) {
        if ((header[0] & 112) || !(header[1] & 128) || ![0, 1, 8, 9, 10].includes(op) ||
            (op >= 8 && (!fin || n > 125)) || (op === 0 && !parts.length) || (op === 1 && parts.length)) {
          return close(peer, 1002);
        }
        const ext = n === 126 ? 2 : n === 127 ? 8 : 0;
        const extra = socket.read(ext + 4);
        if (!extra || extra.length !== ext + 4) return;
        length = !ext ? n : ext === 2 ? extra.readUInt16BE() : Number(extra.readBigUInt64BE());
        if ((ext === 2 && length < 126) || (ext === 8 && length < 65536)) return close(peer, 1002);
        const limit = !peer.room ? KiB : peer.id === 1 ? 512 * KiB : 8 * KiB;
        if (op < 8 && (total + length > limit || parts.length >= 128)) return close(peer, 1009);
        if (!allowed(peer, length)) return close(peer, 1008, 'Слишком много сообщений. Подключись снова.');
        mask = extra.subarray(ext);
      }
      const data = length ? socket.read(length) : Buffer.alloc(0);
      if (!data || data.length !== length) return;
      for (let i = 0; i < length; i++) data[i] ^= mask[i & 3];
      header = mask = null;
      if (op === 8) {
        if (length === 1) return close(peer, 1002);
        const code = length ? data.readUInt16BE() : 1000;
        if (!(code >= 1000 && code <= 1014 && ![1004, 1005, 1006].includes(code) ||
            code >= 3000 && code <= 4999)) return close(peer, 1002);
        return close(peer, isUtf8(data.subarray(2)) ? code : 1007);
      }
      if (op === 9) send(peer, frame(10, data));
      else if (op === 10) peer.pong = Date.now();
      else if (!fin) { parts.push(data); total += length; }
      else {
        message(peer, parts.length ? Buffer.concat([...parts, data]) : data);
        parts = []; total = 0;
      }
    }
  });
}

// Preserve Host behind a reverse proxy. Accept the relay's own origin
// and, only when configured, the single trusted Pages origin.
function allowedOrigin({ origin, host }) {
  if (!origin || !host || /[/?#@\\]/.test(host)) return false;
  if (origin === gameOrigin) return true;
  try {
    const url = new URL(origin);
    return ['http:', 'https:'].includes(url.protocol) && origin === new URL(url.protocol + '//' + host).origin;
  } catch { return false; }
}
server.on('upgrade', (req, socket, head) => {
  const h = req.headers, key = h['sec-websocket-key'];
  socket.on('error', () => socket.destroy());
  function reject(status) {
    socket.end('HTTP/1.1 ' + status + '\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
    socket.setTimeout(1500, () => socket.destroy());
  }
  if (req.url !== '/ws' || req.method !== 'GET' || h.upgrade?.toLowerCase() !== 'websocket' ||
      h['sec-websocket-version'] !== '13' || !/^[A-Za-z0-9+/]{21}[AQgw]==$/.test(key)) return reject('400 Bad Request');
  if (!allowedOrigin(h)) return reject('403 Forbidden');
  if (clients.size >= 256) return reject('503 Service Unavailable');
  const accept = createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.setNoDelay(true);
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
    'Sec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  const now = Date.now();
  const peer = { socket, last: now, pong: now, opened: now, frames: 320, rate: guestRate, bytes: 2 * guestRate };
  clients.add(peer);
  socket.on('end', () => socket.destroy());
  socket.on('close', () => leave(peer));
  receive(peer, head);
});
setInterval(() => {
  const now = Date.now();
  for (const peer of clients) {
    if ((!peer.room && now - peer.opened > 10000) || now - peer.pong > 45000) peer.socket.destroy();
    else send(peer, frame(9, Buffer.alloc(0)));
  }
}, 15000).unref();

server.listen(port, host, () => {
  console.log('Wildvale • http://' + host + ':' + server.address().port);
});
