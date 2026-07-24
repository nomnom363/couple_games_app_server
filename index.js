const express = require('express');
const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');
const { Server: SocketIOServer } = require('socket.io');
const cors = require('cors');

const app = express();
app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 3000;
const server = http.createServer(app);

// Health check endpoint
app.get('/', (req, res) => {
  res.send('🎮 Couple Games Relay Server is Live!');
});

app.get('/api/health', (req, res) => {
  res.json({ status: 'ok', time: new Date().toISOString() });
});

// ==========================================
// 1. PAC-MAN WEBSOCKET SERVER
// ==========================================
const wss = new WebSocketServer({ server, path: '/pacman-ws' });
const pacRooms = new Map();
const pacClients = new Map();

function generateCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code = '';
  for (let i = 0; i < 5; i++) code += chars.charAt(Math.floor(Math.random() * chars.length));
  return code;
}

wss.on('connection', (ws) => {
  const clientId = 'user_' + Math.random().toString(36).substring(2, 9);
  const client = { id: clientId, ws, roomCode: null, role: null };
  pacClients.set(ws, client);

  ws.on('message', (msgRaw) => {
    try {
      const data = JSON.parse(msgRaw.toString());
      handlePacMessage(client, data);
    } catch (e) {}
  });

  ws.on('close', () => {
    handlePacDisconnect(client);
    pacClients.delete(ws);
  });

  ws.send(JSON.stringify({ type: 'CONNECTED', clientId }));
});

function broadcastPac(room, payload, senderWs) {
  const msg = JSON.stringify(payload);
  if (room.p1 && room.p1.ws.readyState === WebSocket.OPEN && room.p1.ws !== senderWs) room.p1.ws.send(msg);
  if (room.p2 && room.p2.ws.readyState === WebSocket.OPEN && room.p2.ws !== senderWs) room.p2.ws.send(msg);
}

function handlePacMessage(client, data) {
  switch (data.type) {
    case 'CREATE_ROOM': {
      const mode = data.mode || 'ONLINE_COOP';
      const code = generateCode();
      const room = { code, mode, p1: client, p2: null, createdAt: Date.now() };
      pacRooms.set(code, room);
      client.roomCode = code;
      client.role = 'P1';
      client.ws.send(JSON.stringify({ type: 'ROOM_JOINED', roomCode: code, role: 'P1', mode, p1Connected: true, p2Connected: false }));
      break;
    }
    case 'JOIN_ROOM': {
      const code = (data.roomCode || '').toUpperCase().trim();
      const room = pacRooms.get(code);
      if (!room) { client.ws.send(JSON.stringify({ type: 'ERROR', message: `Room "${code}" not found.` })); return; }
      if (room.p1 && room.p2) { client.ws.send(JSON.stringify({ type: 'ERROR', message: `Room "${code}" is full!` })); return; }

      client.roomCode = code;
      if (!room.p1) { room.p1 = client; client.role = 'P1'; }
      else { room.p2 = client; client.role = 'P2'; }

      client.ws.send(JSON.stringify({ type: 'ROOM_JOINED', roomCode: code, role: client.role, mode: room.mode, p1Connected: !!room.p1, p2Connected: !!room.p2 }));
      broadcastPac(room, { type: 'ROOM_STATUS', p1Connected: !!room.p1, p2Connected: !!room.p2, mode: room.mode });
      break;
    }
    case 'INPUT': {
      if (!client.roomCode) return;
      const room = pacRooms.get(client.roomCode);
      if (room) broadcastPac(room, { type: 'PEER_INPUT', role: client.role, dir: data.dir, ability: data.ability }, client.ws);
      break;
    }
    case 'STATE_SYNC': {
      if (!client.roomCode || client.role !== 'P1') return;
      const room = pacRooms.get(client.roomCode);
      if (room) broadcastPac(room, { type: 'STATE_SYNC', state: data.state }, client.ws);
      break;
    }
    case 'RESTART_GAME': {
      if (!client.roomCode) return;
      const room = pacRooms.get(client.roomCode);
      if (room) broadcastPac(room, { type: 'RESTART_GAME' });
      break;
    }
    case 'CHAT': {
      if (!client.roomCode) return;
      const room = pacRooms.get(client.roomCode);
      if (room) broadcastPac(room, { type: 'CHAT', role: client.role, text: data.text, time: Date.now() });
      break;
    }
    case 'PING': {
      client.ws.send(JSON.stringify({ type: 'PONG' }));
      break;
    }
  }
}

function handlePacDisconnect(client) {
  if (client.roomCode) {
    const room = pacRooms.get(client.roomCode);
    if (room) {
      if (room.p1 === client) room.p1 = null;
      if (room.p2 === client) room.p2 = null;
      if (!room.p1 && !room.p2) pacRooms.delete(client.roomCode);
      else broadcastPac(room, { type: 'ROOM_STATUS', p1Connected: !!room.p1, p2Connected: !!room.p2, mode: room.mode });
    }
  }
}

// ==========================================
// 2. TETRIS SOCKET.IO SERVER
// ==========================================
const io = new SocketIOServer(server, { cors: { origin: '*', methods: ['GET', 'POST'] } });
const tetrisRooms = {};

io.on('connection', (socket) => {
  let currentRoomId = null;

  socket.on('create_room', ({ mode, playerName }) => {
    const roomId = Math.random().toString(36).substring(2, 8).toUpperCase();
    const seed = Math.floor(Math.random() * 1000000);

    tetrisRooms[roomId] = {
      id: roomId, mode, seed,
      players: { [socket.id]: { id: socket.id, name: playerName || 'Player 1', ready: true, slot: 1 } },
      status: 'waiting'
    };

    currentRoomId = roomId;
    socket.join(roomId);
    socket.emit('room_created', { roomId, room: tetrisRooms[roomId], slot: 1 });
  });

  socket.on('join_room', ({ roomId, playerName }) => {
    const cleanRoomId = (roomId || '').trim().toUpperCase();
    const room = tetrisRooms[cleanRoomId];

    if (!room) { socket.emit('room_error', { message: 'Room not found. Please check code.' }); return; }
    if (Object.keys(room.players).length >= 2) { socket.emit('room_error', { message: 'Room is full.' }); return; }

    const existingSlot = Object.values(room.players)[0]?.slot === 1 ? 2 : 1;
    room.players[socket.id] = { id: socket.id, name: playerName || `Player ${existingSlot}`, ready: true, slot: existingSlot };

    currentRoomId = cleanRoomId;
    socket.join(cleanRoomId);

    socket.emit('room_joined', { roomId: cleanRoomId, room, slot: existingSlot });
    io.to(cleanRoomId).emit('room_updated', { room });

    if (Object.keys(room.players).length === 2) {
      room.status = 'playing';
      io.to(cleanRoomId).emit('game_start', { seed: room.seed, room });
    }
  });

  socket.on('sync_state', (payload) => {
    if (currentRoomId && tetrisRooms[currentRoomId]) {
      socket.to(currentRoomId).emit('remote_state_updated', { senderId: socket.id, payload });
    }
  });

  socket.on('send_attack', ({ garbageCount }) => {
    if (currentRoomId && tetrisRooms[currentRoomId]) {
      socket.to(currentRoomId).emit('receive_attack', { senderId: socket.id, garbageCount });
    }
  });

  socket.on('coop_action', (actionData) => {
    if (currentRoomId && tetrisRooms[currentRoomId]) {
      socket.to(currentRoomId).emit('coop_remote_action', actionData);
    }
  });

  socket.on('player_game_over', ({ score }) => {
    if (currentRoomId && tetrisRooms[currentRoomId]) {
      tetrisRooms[currentRoomId].status = 'ended';
      io.to(currentRoomId).emit('game_ended', { loserId: socket.id, finalScore: score });
    }
  });

  socket.on('request_rematch', () => {
    if (currentRoomId && tetrisRooms[currentRoomId]) {
      const room = tetrisRooms[currentRoomId];
      room.seed = Math.floor(Math.random() * 1000000);
      room.status = 'playing';
      io.to(currentRoomId).emit('game_start', { seed: room.seed, room });
    }
  });

  socket.on('disconnect', () => {
    if (currentRoomId && tetrisRooms[currentRoomId]) {
      delete tetrisRooms[currentRoomId].players[socket.id];
      if (Object.keys(tetrisRooms[currentRoomId].players).length === 0) {
        delete tetrisRooms[currentRoomId];
      } else {
        io.to(currentRoomId).emit('player_left', { playerId: socket.id });
        io.to(currentRoomId).emit('room_updated', { room: tetrisRooms[currentRoomId] });
      }
    }
  });
});

server.listen(PORT, () => {
  console.log(`🚀 Relay Server running on port ${PORT}`);
});
