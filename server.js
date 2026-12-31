const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const multer = require('multer');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');

const app = express();
app.set('trust proxy', 1);

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*' },
});

const PORT = process.env.PORT || 3000;
const UPLOAD_DIR = path.join(__dirname, 'uploads');
fs.mkdirSync(UPLOAD_DIR, { recursive: true });

// Загрузка фото и видео (до 25 МБ)
const storage = multer.diskStorage({
  destination: (_, __, cb) => cb(null, UPLOAD_DIR),
  filename: (_, file, cb) => {
    const ext = path.extname(file.originalname).toLowerCase() || '';
    cb(null, `${Date.now()}-${crypto.randomBytes(6).toString('hex')}${ext}`);
  },
});

const upload = multer({
  storage,
  limits: { fileSize: 25 * 1024 * 1024 },
  fileFilter: (_, file, cb) => {
    if (file.mimetype.startsWith('image/') || file.mimetype.startsWith('video/')) {
      cb(null, true);
    } else {
      cb(new Error('Разрешены только фото и видео'));
    }
  },
});

app.use(express.static(path.join(__dirname, 'public')));
app.use('/uploads', express.static(UPLOAD_DIR));

app.get('/health', (_, res) => res.status(200).json({ ok: true }));

// Эндпоинт для загрузки медиа
app.post('/upload', upload.single('media'), (req, res) => {
  if (!req.file) return res.status(400).json({ error: 'Файл не получен' });
  const mediaType = req.file.mimetype.startsWith('video/') ? 'video' : 'image';
  res.json({
    url: `/uploads/${req.file.filename}`,
    filename: req.file.filename,
    mediaType,
  });
});

app.use((err, _, res, __) => {
  res.status(400).json({ error: err.message || 'Ошибка загрузки' });
});

// Очередь и активные пары в памяти
const waitingQueue = [];
const activeChats = new Map(); // socket.id -> { partnerId, roomId }
const roomFiles = new Map();   // roomId -> Set<filename>

function broadcastOnline() {
  io.emit('online', io.engine.clientsCount);
}

function removeFromQueue(socketId) {
  const idx = waitingQueue.indexOf(socketId);
  if (idx !== -1) waitingQueue.splice(idx, 1);
}

function cleanupRoomFiles(roomId) {
  const files = roomFiles.get(roomId);
  if (!files) return;
  for (const name of files) {
    const safePath = path.join(UPLOAD_DIR, path.basename(name));
    fs.unlink(safePath, () => {});
  }
  roomFiles.delete(roomId);
}

function leaveCurrentChat(socket, notifyPartner = true) {
  removeFromQueue(socket.id);
  const chat = activeChats.get(socket.id);
  if (!chat) return;

  const { partnerId, roomId } = chat;
  activeChats.delete(socket.id);
  activeChats.delete(partnerId);
  socket.leave(roomId);

  const partnerSocket = io.sockets.sockets.get(partnerId);
  if (partnerSocket) {
    partnerSocket.leave(roomId);
    if (notifyPartner) partnerSocket.emit('partner_left');
  }

  cleanupRoomFiles(roomId);
}

io.on('connection', (socket) => {
  broadcastOnline();

  socket.on('find', () => {
    leaveCurrentChat(socket, true);

    let partnerSocket = null;
    while (waitingQueue.length > 0) {
      const candidateId = waitingQueue.shift();
      if (candidateId === socket.id) continue;
      const candidate = io.sockets.sockets.get(candidateId);
      if (candidate && !activeChats.has(candidateId)) {
        partnerSocket = candidate;
        break;
      }
    }

    if (partnerSocket) {
      const roomId = `room_${crypto.randomBytes(8).toString('hex')}`;
      socket.join(roomId);
      partnerSocket.join(roomId);

      activeChats.set(socket.id, { partnerId: partnerSocket.id, roomId });
      activeChats.set(partnerSocket.id, { partnerId: socket.id, roomId });
      roomFiles.set(roomId, new Set());

      io.to(roomId).emit('matched');
    } else {
      waitingQueue.push(socket.id);
      socket.emit('searching');
    }
  });

  socket.on('message', (payload = {}) => {
    const chat = activeChats.get(socket.id);
    if (!chat) return;

    const text = typeof payload.text === 'string' ? payload.text.trim().slice(0, 2000) : '';
    const mediaUrl = typeof payload.mediaUrl === 'string' && payload.mediaUrl.startsWith('/uploads/')
      ? payload.mediaUrl
      : null;
    const mediaType = payload.mediaType === 'video' ? 'video' : (mediaUrl ? 'image' : null);

    if (!text && !mediaUrl) return;

    if (mediaUrl) {
      const files = roomFiles.get(chat.roomId);
      if (files) files.add(path.basename(mediaUrl));
    }

    socket.to(chat.roomId).emit('message', {
      text,
      mediaUrl,
      mediaType,
      time: Date.now(),
    });
  });

  socket.on('typing', (isTyping) => {
    const chat = activeChats.get(socket.id);
    if (chat) socket.to(chat.roomId).emit('typing', Boolean(isTyping));
  });

  socket.on('leave', () => {
    leaveCurrentChat(socket, true);
    socket.emit('left');
  });

  socket.on('disconnect', () => {
    leaveCurrentChat(socket, true);
    setTimeout(broadcastOnline, 100);
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Лесалим запущен на порту ${PORT}`);
});
