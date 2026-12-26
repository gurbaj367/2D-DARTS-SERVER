/**
 * 2D DARTS — Production Socket.io Multiplayer Server (301 / Double-Out)
 *
 * Compatible with every event emitted by 2D_DARTS.html:
 *   Client -> Server: create_room, join_room, quick_match, lock_x, throw, emote, rematch, leave_room
 *   Server -> Client: room_created, room_error, match_start, opponent_lock_x, opponent_throw,
 *                     opponent_emote, opponent_left, rematch_ready
 */
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const PORT = Number(process.env.PORT) || 3000;
const ALLOWED_ORIGIN = process.env.ALLOWED_ORIGIN || '*';
const ROOM_IDLE_TTL_MS = 30 * 60 * 1000; // 30 minutes
const CLEANUP_INTERVAL_MS = 5 * 60 * 1000;
const ALLOWED_EMOTES = new Set(['🎯', '🔥', '👏', '😱']);
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: ALLOWED_ORIGIN === '*' ? '*' : ALLOWED_ORIGIN.split(',').map(s => s.trim()),
    methods: ['GET', 'POST']
  },
  pingInterval: 20000,
  pingTimeout: 20000,
  allowEIO3: true,
  perMessageDeflate: false,
  httpCompression: false
});

const rooms = new Map();       // code -> { code, scoreMode, doubleOut, hostId, players, rematchVotes, updatedAt }
const socketRoom = new Map();  // socket.id -> code
const quickQueue = [];         // [{ id, name, scoreMode, doubleOut, joinedAt }]

function healthPayload() {
  return {
    status: 'ok',
    game: '2d-darts',
    rooms: rooms.size,
    queued: quickQueue.length,
    uptimeSec: Math.floor(process.uptime())
  };
}

app.use((_req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', ALLOWED_ORIGIN === '*' ? '*' : ALLOWED_ORIGIN);
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (_req.method === 'OPTIONS') return res.sendStatus(204);
  next();
});

app.get('/', (_req, res) => res.json(healthPayload()));
app.get('/health', (_req, res) => res.json(healthPayload()));

function makeCode() {
  for (let attempt = 0; attempt < 40; attempt++) {
    let code = '';
    for (let i = 0; i < 4; i++) {
      code += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)];
    }
    if (!rooms.has(code)) return code;
  }
  return String(Date.now()).slice(-4);
}

function cleanName(name) {
  return String(name || 'Player').replace(/[^\w\s-]/g, '').trim().slice(0, 14) || 'Player';
}

function cleanCode(code) {
  return String(code || '').replace(/[^A-Za-z0-9]/g, '').trim().toUpperCase().slice(0, 4);
}

function clampCoord(val) {
  if (typeof val !== 'number' || !Number.isFinite(val)) return null;
  return Math.max(-1.1, Math.min(1.1, val));
}

function removeFromQueue(socketId) {
  for (let i = quickQueue.length - 1; i >= 0; i--) {
    if (quickQueue[i].id === socketId) quickQueue.splice(i, 1);
  }
}

function leaveCurrentRoom(socket) {
  removeFromQueue(socket.id);

  const code = socketRoom.get(socket.id);
  if (!code) return;
  socketRoom.delete(socket.id);
  socket.leave(code);

  const room = rooms.get(code);
  if (!room) return;
  room.players = room.players.filter(p => p.id !== socket.id);
  room.rematchVotes.delete(socket.id);
  room.updatedAt = Date.now();

  if (room.players.length === 0) {
    rooms.delete(code);
  } else {
    room.hostId = room.players[0].id;
    socket.to(code).emit('opponent_left');
  }
}

// Periodic cleanup of stale / disconnected rooms & queue entries
const cleanupTimer = setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms.entries()) {
    const alive = room.players.filter(p => io.sockets.sockets.has(p.id));
    if (alive.length === 0 || (now - room.updatedAt) > ROOM_IDLE_TTL_MS) {
      for (const p of room.players) socketRoom.delete(p.id);
      rooms.delete(code);
    }
  }
  for (let i = quickQueue.length - 1; i >= 0; i--) {
    if (!io.sockets.sockets.has(quickQueue[i].id) || (now - quickQueue[i].joinedAt) > ROOM_IDLE_TTL_MS) {
      quickQueue.splice(i, 1);
    }
  }
}, CLEANUP_INTERVAL_MS);
cleanupTimer.unref();

io.on('connection', (socket) => {
  socket.on('create_room', (payload = {}) => {
    leaveCurrentRoom(socket);
    const code = makeCode();
    const player = { id: socket.id, name: cleanName(payload.name) };
    const room = {
      code,
      scoreMode: '301',
      doubleOut: !!payload.doubleOut,
      hostId: socket.id,
      players: [player],
      rematchVotes: new Set(),
      updatedAt: Date.now()
    };
    rooms.set(code, room);
    socketRoom.set(socket.id, code);
    socket.join(code);
    socket.emit('room_created', { code });
  });

  socket.on('join_room', (payload = {}) => {
    const key = cleanCode(payload.code);
    if (key.length < 4) {
      return socket.emit('room_error', { message: 'Invalid room code.' });
    }
    const room = rooms.get(key);
    if (!room) {
      return socket.emit('room_error', { message: `Room ${key} not found.` });
    }
    if (room.players.some(p => p.id === socket.id)) {
      return socket.emit('room_error', { message: 'Already in this room.' });
    }
    if (room.players.length >= 2) {
      return socket.emit('room_error', { message: `Room ${key} is full.` });
    }
    leaveCurrentRoom(socket);
    room.players.push({ id: socket.id, name: cleanName(payload.name) });
    room.updatedAt = Date.now();
    socketRoom.set(socket.id, key);
    socket.join(key);
    io.to(key).emit('match_start', {
      code: key,
      hostId: room.hostId,
      scoreMode: room.scoreMode,
      doubleOut: room.doubleOut,
      players: room.players
    });
  });

  socket.on('quick_match', (payload = {}) => {
    leaveCurrentRoom(socket);
    const me = {
      id: socket.id,
      name: cleanName(payload.name),
      scoreMode: '301',
      doubleOut: !!payload.doubleOut,
      joinedAt: Date.now()
    };
    const matchIdx = quickQueue.findIndex(
      q => q.id !== socket.id && q.doubleOut === me.doubleOut
    );
    if (matchIdx !== -1) {
      const opp = quickQueue.splice(matchIdx, 1)[0];
      const oppSock = io.sockets.sockets.get(opp.id);
      if (!oppSock) {
        quickQueue.push(me);
        return;
      }
      const code = makeCode();
      const players = [
        { id: opp.id, name: opp.name },
        { id: me.id, name: me.name }
      ];
      const room = {
        code,
        scoreMode: '301',
        doubleOut: me.doubleOut,
        hostId: opp.id,
        players,
        rematchVotes: new Set(),
        updatedAt: Date.now()
      };
      rooms.set(code, room);
      socketRoom.set(opp.id, code);
      socketRoom.set(me.id, code);
      oppSock.join(code);
      socket.join(code);
      io.to(code).emit('match_start', {
        code,
        hostId: opp.id,
        scoreMode: '301',
        doubleOut: me.doubleOut,
        players
      });
    } else {
      quickQueue.push(me);
      socket.emit('quick_match_queued');
    }
  });

  socket.on('aim_sync', (payload = {}) => {
    const code = socketRoom.get(socket.id);
    const nx = clampCoord(payload.nx);
    const ny = clampCoord(payload.ny);
    if (code && nx !== null && ny !== null) {
      const p = payload.p === 'aimY' ? 'aimY' : 'aimX';
      socket.volatile.to(code).emit('opponent_aim', { p, nx, ny });
    }
  });

  socket.on('lock_x', (payload = {}) => {
    const code = socketRoom.get(socket.id);
    const nx = clampCoord(payload.nx);
    if (code && nx !== null) {
      const room = rooms.get(code);
      if (room) room.updatedAt = Date.now();
      socket.to(code).emit('opponent_lock_x', { nx });
    }
  });

  socket.on('throw', (payload = {}) => {
    const code = socketRoom.get(socket.id);
    const nx = clampCoord(payload.nx);
    const ny = clampCoord(payload.ny);
    if (code && nx !== null && ny !== null) {
      const room = rooms.get(code);
      if (room) room.updatedAt = Date.now();
      const out = { nx, ny };
      if (typeof payload.t === 'number' && Number.isFinite(payload.t)) out.t = payload.t;
      socket.to(code).emit('opponent_throw', out);
    }
  });

  socket.on('emote', (payload = {}) => {
    const code = socketRoom.get(socket.id);
    if (code && ALLOWED_EMOTES.has(payload.emoji)) {
      socket.to(code).emit('opponent_emote', { emoji: payload.emoji });
    }
  });

  socket.on('rematch', () => {
    const code = socketRoom.get(socket.id);
    const room = code ? rooms.get(code) : null;
    if (!room || room.players.length < 2) return;
    room.rematchVotes.add(socket.id);
    room.updatedAt = Date.now();
    if (room.rematchVotes.size >= 2) {
      room.rematchVotes.clear();
      io.to(code).emit('rematch_ready');
    }
  });

  socket.on('leave_room', () => leaveCurrentRoom(socket));
  socket.on('disconnect', () => leaveCurrentRoom(socket));
});

function shutdown() {
  clearInterval(cleanupTimer);
  io.close(() => {
    server.close(() => process.exit(0));
  });
  setTimeout(() => process.exit(0), 5000).unref();
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

server.listen(PORT, () => {
  console.log(`2D Darts server listening on port ${PORT}`);
});
