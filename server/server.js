// Servidor minimo de salas para Kingdom Hearts Tactics.
// Solo reparte mensajes entre los jugadores de una sala; no guarda nada en disco.
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX_HUMANS = 4;
const ROOM_IDLE_MS = 30 * 60 * 1000;
const GRACE_MS = 21 * 1000;     // tiempo que se guarda el sitio de quien pierde la conexion en plena partida
const BUF_MAX = 600;            // mensajes que se guardan para quien esta reconectando
const crypto = require('crypto');

const server = http.createServer((req, res) => {
  // Render hace peticiones HTTP a "/" para comprobar que el servicio vive
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('KH Tactics relay OK  version=1.83  salas=' + rooms.size + '\n');
});
const wss = new WebSocketServer({ server, maxPayload: 256 * 1024 });

const rooms = new Map();       // codigo -> { code, hostId, clients: Map(id -> ws), names: Map(id -> nombre), started, last }
let nextId = 1;

function newCode() {
  for (let i = 0; i < 200; i++) {
    const c = String(Math.floor(1000 + Math.random() * 9000));
    if (!rooms.has(c)) return c;
  }
  return null;
}
function send(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}
function lobbyOf(room) {
  const players = [];
  for (const [id, name] of room.names) players.push({ id, name, host: id === room.hostId, away: !!(room.away && room.away.has(id)) });
  return { t: 'lobby', code: room.code, host: room.hostId, started: room.started, players };
}
function broadcast(room, obj) {
  for (const ws of room.clients.values()) send(ws, obj);
}
function cleanName(n) {
  n = String(n || 'Jugador').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 16);
  return n || 'Jugador';
}
// la conexion se cayo en plena partida: se guarda su sitio unos segundos y se le acumulan los mensajes
function goAway(ws) {
  const room = ws.room;
  if (!room || !room.started || !ws.token) return false;
  if (room.clients.get(ws.id) !== ws) return false;
  room.clients.delete(ws.id);
  ws.room = null;
  if (!room.away) room.away = new Map();
  const rec = { buf: [], timer: null };
  rec.timer = setTimeout(() => finalLeave(room, ws.id), GRACE_MS);
  room.away.set(ws.id, rec);
  broadcast(room, { t: 'away', id: ws.id });
  broadcast(room, lobbyOf(room));
  return true;
}
function finalLeave(room, id) {
  const rec = room.away && room.away.get(id);
  if (rec) {
    clearTimeout(rec.timer);
    room.away.delete(id);
  }
  room.clients.delete(id);
  room.names.delete(id);
  room.tokens_ok.delete(id);
  if (room.names.size === 0) {
    rooms.delete(room.code);
    return;
  }
  if (id === room.hostId) {
    if (!room.started) {
      broadcast(room, { t: 'closed', reason: 'host_left' });
      for (const client of room.clients.values()) client.room = null;
      rooms.delete(room.code);
      return;
    }
    // El siguiente anfitrión puede seguir reconectando cuando vence el plazo del anterior.
    room.hostId = Math.min(...room.names.keys());
  }
  broadcast(room, { t: 'left', id });
  broadcast(room, lobbyOf(room));
}
function leave(ws) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  finalLeave(room, ws.id);
}

wss.on('connection', (ws) => {
  ws.id = nextId++;
  ws.room = null;
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  send(ws, { t: 'hello', id: ws.id });

  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw.toString()); } catch { return; }
    if (!m || typeof m.t !== 'string') return;

    if (m.t === 'ping') { send(ws, { t: 'pong', n: m.n }); return; }

    if (m.t === 'create') {
      if (ws.room) leave(ws);
      const code = newCode();
      if (!code) { send(ws, { t: 'err', code: 'busy' }); return; }
      const room = { code, hostId: ws.id, clients: new Map(), names: new Map(), started: false, last: Date.now() };
      room.clients.set(ws.id, ws);
      room.names.set(ws.id, cleanName(m.name));
      ws.room = room;
      ws.token = crypto.randomBytes(8).toString('hex');
      room.tokens_ok = new Map([[ws.id, ws.token]]);
      rooms.set(code, room);
      send(ws, { t: 'joined', id: ws.id, code, token: ws.token });
      broadcast(room, lobbyOf(room));
      return;
    }

    if (m.t === 'join') {
      if (ws.room) leave(ws);
      const room = rooms.get(String(m.code || '').trim());
      if (!room) { send(ws, { t: 'err', code: 'no_room' }); return; }
      if (room.started) { send(ws, { t: 'err', code: 'started' }); return; }
      if (room.clients.size >= MAX_HUMANS) { send(ws, { t: 'err', code: 'full' }); return; }
      let name = cleanName(m.name);
      const taken = new Set(room.names.values());
      if (taken.has(name)) { let k = 2; while (taken.has(name + ' ' + k)) k++; name = name + ' ' + k; }
      room.clients.set(ws.id, ws);
      room.names.set(ws.id, name);
      ws.room = room;
      room.last = Date.now();
      ws.token = crypto.randomBytes(8).toString('hex');
      if (!room.tokens_ok) room.tokens_ok = new Map();
      room.tokens_ok.set(ws.id, ws.token);
      send(ws, { t: 'joined', id: ws.id, code: room.code, token: ws.token });
      broadcast(room, lobbyOf(room));
      return;
    }

    if (m.t === 'rejoin') {
      const room = rooms.get(String(m.code || '').trim());
      const id = Number(m.id);
      if (!room || !room.names.has(id) || !room.tokens_ok || room.tokens_ok.get(id) !== String(m.token || '')) { send(ws, { t: 'err', code: 'no_room' }); return; }
      const old = room.clients.get(id);
      if (old && old !== ws) { old.room = null; room.clients.delete(id); try { old.terminate(); } catch {} }
      let buf = [];
      if (room.away && room.away.has(id)) { const rec = room.away.get(id); clearTimeout(rec.timer); buf = rec.buf; room.away.delete(id); }
      ws.id = id; ws.token = String(m.token); ws.room = room;
      room.clients.set(id, ws);
      room.last = Date.now();
      send(ws, { t: 'joined', id, code: room.code, token: ws.token, rejoin: true });
      broadcast(room, lobbyOf(room));
      for (const b of buf) send(ws, b);
      broadcast(room, { t: 'back', id });
      return;
    }

    const room = ws.room;
    if (!room) return;
    room.last = Date.now();

    if (m.t === 'leave') { ws.token = null; leave(ws); send(ws, { t: 'left_room' }); return; }

    if (m.t === 'start') {
      if (ws.id !== room.hostId) return;
      room.started = true;
      const seed = Math.floor(Math.random() * 2147483647);
      broadcast(room, { t: 'start', seed, mode: m.mode || '', ranked: false, players: lobbyOf(room).players });
      return;
    }

    // mensaje libre entre jugadores (se usara en las fases siguientes)
    if (m.t === 'relay') {
      const out = { t: 'relay', from: ws.id, d: m.d };
      const hold = (id) => { const rec = room.away && room.away.get(id); if (rec && rec.buf.length < BUF_MAX) rec.buf.push(out); };
      if (m.to === 'all' || m.to === undefined) {
        for (const [id, c] of room.clients) if (id !== ws.id) send(c, out);
        if (room.away) for (const id of room.away.keys()) hold(id);
      } else {
        const c = room.clients.get(Number(m.to));
        if (c) send(c, out); else hold(Number(m.to));
      }
    }
  });

  ws.on('close', () => { if (!goAway(ws)) leave(ws); });
  ws.on('error', () => {});
});

// latidos: cierra conexiones muertas y limpia salas abandonadas
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    try { ws.ping(); } catch {}
  }
  const now = Date.now();
  for (const [code, room] of rooms) {
    if (now - room.last > ROOM_IDLE_MS) {
      broadcast(room, { t: 'closed', reason: 'idle' });
      rooms.delete(code);
    }
  }
}, 30000);

server.listen(PORT, () => console.log('KH Tactics relay escuchando en puerto ' + PORT));
