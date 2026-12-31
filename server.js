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
  maxHttpBufferSize: 1e6, // лимит 1 МБ на сокет-пакет
  pingTimeout: 20000,
  pingInterval: 25000,
});

const PORT = process.env.PORT || 3000;
const UPLOAD_DIR = path.join(__dirname, 'uploads');
fs.mkdirSync(UPLOAD_DIR, { recursive: true });

// ==========================================
// Защита слабого инстанса (512 MB RAM Render)
// ==========================================
const LIMITS = {
  MAX_FILE_BYTES: 15 * 1024 * 1024, // 15 МБ
  MAX_UPLOAD_PER_MIN: 8,
  MAX_HTTP_PER_MIN: 120,
  MSG_COOLDOWN_MS: 450,
  MAX_MSG_PER_10S: 10,
  FIND_COOLDOWN_MS: 1200,
  MAX_SOCKETS_PER_IP: 6,
  MAX_TEXT_LEN: 1500,
  FILE_TTL_MS: 20 * 60 * 1000,
  BLOCK_TTL_MS: 60 * 60 * 1000,     // не сводить пару снова 1 час после жалобы
  REPORT_COOLDOWN_MS: 2000,
};

const VALID_GENDERS = new Set(['any', 'm', 'f']);

const ipHttpHits = new Map();
const ipUploadHits = new Map();
const ipSockets = new Map();

// Черный список пар (ключ: `${socketId_or_ip}|${other_id_or_ip}` -> timestamp истечения)
const blockedPairs = new Map();
// Счетчик жалоб на IP (для логов / мягкого контроля)
const reportsByIp = new Map();

function getClientIp(reqOrHandshake) {
  const forwarded = reqOrHandshake.headers?.['x-forwarded-for'];
  if (typeof forwarded === 'string' && forwarded.length > 0) {
    return forwarded.split(',')[0].trim();
  }
  return reqOrHandshake.socket?.remoteAddress || reqOrHandshake.address || 'unknown';
}

function pairKey(a, b) {
  return a < b ? `${a}|${b}` : `${b}|${a}`;
}

function isPairBlocked(idA, ipA, idB, ipB) {
  const now = Date.now();
  const k1 = pairKey(`s:${idA}`, `s:${idB}`);
  const k2 = pairKey(`ip:${ipA}`, `ip:${ipB}`);

  const exp1 = blockedPairs.get(k1);
  if (exp1 && exp1 > now) return true;
  if (exp1) blockedPairs.delete(k1);

  if (ipA !== ipB) {
    const exp2 = blockedPairs.get(k2);
    if (exp2 && exp2 > now) return true;
    if (exp2) blockedPairs.delete(k2);
  }
  return false;
}

function blockPair(idA, ipA, idB, ipB) {
  const exp = Date.now() + LIMITS.BLOCK_TTL_MS;
  blockedPairs.set(pairKey(`s:${idA}`, `s:${idB}`), exp);
  if (ipA !== ipB) {
    blockedPairs.set(pairKey(`ip:${ipA}`, `ip:${ipB}`), exp);
  }
}

function checkRateLimit(map, key, maxHits, windowMs) {
  const now = Date.now();
  let entry = map.get(key);
  if (!entry || now - entry.start > windowMs) {
    entry = { start: now, count: 1 };
    map.set(key, entry);
    return true;
  }
  entry.count += 1;
  return entry.count <= maxHits;
}

// Периодическая чистка счётчиков, банов и забытых файлов
setInterval(() => {
  const now = Date.now();
  for (const [k, v] of ipHttpHits) {
    if (now - v.start > 120000) ipHttpHits.delete(k);
  }
  for (const [k, v] of ipUploadHits) {
    if (now - v.start > 120000) ipUploadHits.delete(k);
  }
  for (const [k, exp] of blockedPairs) {
    if (exp <= now) blockedPairs.delete(k);
  }

  fs.readdir(UPLOAD_DIR, (err, files) => {
    if (err) return;
    for (const file of files) {
      const full = path.join(UPLOAD_DIR, file);
      fs.stat(full, (statErr, stats) => {
        if (!statErr && now - stats.mtimeMs > LIMITS.FILE_TTL_MS) {
          fs.unlink(full, () => {});
        }
      });
    }
  });
}, 60 * 1000).unref();

// Базовый HTTP rate-limit
app.use((req, res, next) => {
  if (req.path === '/health') return next();
  const ip = getClientIp(req);
  if (!checkRateLimit(ipHttpHits, ip, LIMITS.MAX_HTTP_PER_MIN, 60 * 1000)) {
    return res.status(429).json({ error: 'Слишком много запросов. Подожди немного.' });
  }
  next();
});

// Настройка загрузки фото и видео
const storage = multer.diskStorage({
  destination: (_, __, cb) => cb(null, UPLOAD_DIR),
  filename: (_, file, cb) => {
    const ext = path.extname(file.originalname).toLowerCase() || '';
    cb(null, `${Date.now()}-${crypto.randomBytes(6).toString('hex')}${ext}`);
  },
});

const upload = multer({
  storage,
  limits: { fileSize: LIMITS.MAX_FILE_BYTES },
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

app.post(
  '/upload',
  (req, res, next) => {
    const ip = getClientIp(req);
    if (!checkRateLimit(ipUploadHits, ip, LIMITS.MAX_UPLOAD_PER_MIN, 60 * 1000)) {
      return res.status(429).json({ error: 'Слишком частая загрузка медиа. Подожди минуту.' });
    }
    next();
  },
  upload.single('media'),
  (req, res) => {
    if (!req.file) return res.status(400).json({ error: 'Файл не получен' });
    const mediaType = req.file.mimetype.startsWith('video/') ? 'video' : 'image';
    res.json({
      url: `/uploads/${req.file.filename}`,
      filename: req.file.filename,
      mediaType,
    });
  }
);

app.use((err, _, res, __) => {
  if (err && err.code === 'LIMIT_FILE_SIZE') {
    return res.status(400).json({ error: 'Файл слишком большой (максимум 15 МБ).' });
  }
  res.status(400).json({ error: err.message || 'Ошибка загрузки' });
});

// Очередь и активные пары в памяти
// waitingQueue: Array<{ socketId, ip, myGender, seekGender }>
const waitingQueue = [];
const activeChats = new Map(); // socket.id -> { partnerId, partnerIp, roomId }
const roomFiles = new Map();   // roomId -> Set<filename>

function sanitizeFilters(raw = {}) {
  const myGender = VALID_GENDERS.has(raw.myGender) ? raw.myGender : 'any';
  const seekGender = VALID_GENDERS.has(raw.seekGender) ? raw.seekGender : 'any';
  return { myGender, seekGender };
}

function genderMatches(seekerSeek, candidateMy) {
  if (seekerSeek === 'any') return true;
  if (candidateMy === 'any') return false;
  return seekerSeek === candidateMy;
}

function broadcastOnline() {
  io.emit('online', io.engine.clientsCount);
}

function removeFromQueue(socketId) {
  const idx = waitingQueue.findIndex((item) => item.socketId === socketId);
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
  if (!chat) return null;

  const { partnerId, partnerIp, roomId } = chat;
  activeChats.delete(socket.id);
  activeChats.delete(partnerId);
  socket.leave(roomId);

  const partnerSocket = io.sockets.sockets.get(partnerId);
  if (partnerSocket) {
    partnerSocket.leave(roomId);
    if (notifyPartner) partnerSocket.emit('partner_left');
  }

  cleanupRoomFiles(roomId);
  return { partnerId, partnerIp };
}

function findMatchFor(socket, ip, filters) {
  removeFromQueue(socket.id);

  // Поиск совпадения по полу (с учётом блока после жалобы)
  for (let i = 0; i < waitingQueue.length; i += 1) {
    const candidate = waitingQueue[i];
    if (candidate.socketId === socket.id) continue;

    const candidateSocket = io.sockets.sockets.get(candidate.socketId);
    if (!candidateSocket || activeChats.has(candidate.socketId)) {
      waitingQueue.splice(i, 1);
      i -= 1;
      continue;
    }

    if (isPairBlocked(socket.id, ip, candidate.socketId, candidate.ip)) {
      continue;
    }

    const okGender =
      genderMatches(filters.seekGender, candidate.myGender) &&
      genderMatches(candidate.seekGender, filters.myGender);

    if (okGender) {
      waitingQueue.splice(i, 1);
      const roomId = `room_${crypto.randomBytes(8).toString('hex')}`;
      socket.join(roomId);
      candidateSocket.join(roomId);

      activeChats.set(socket.id, {
        partnerId: candidate.socketId,
        partnerIp: candidate.ip,
        roomId,
      });
      activeChats.set(candidate.socketId, {
        partnerId: socket.id,
        partnerIp: ip,
        roomId,
      });
      roomFiles.set(roomId, new Set());

      io.to(roomId).emit('matched');
      return true;
    }
  }

  waitingQueue.push({
    socketId: socket.id,
    ip,
    ...filters,
  });
  socket.emit('searching');
  return false;
}

io.on('connection', (socket) => {
  const ip = getClientIp(socket.handshake);
  const currentCount = ipSockets.get(ip) || 0;
  if (currentCount >= LIMITS.MAX_SOCKETS_PER_IP) {
    socket.disconnect(true);
    return;
  }
  ipSockets.set(ip, currentCount + 1);

  const spamState = {
    lastMsgAt: 0,
    lastFindAt: 0,
    lastReportAt: 0,
    msgTimestamps: [],
    lastTypingAt: 0,
    lastFilters: sanitizeFilters(),
  };

  broadcastOnline();

  socket.on('find', (rawFilters) => {
    const now = Date.now();
    if (now - spamState.lastFindAt < LIMITS.FIND_COOLDOWN_MS) {
      socket.emit('rate_limit', 'Не так быстро — подожди секунду перед новым поиском.');
      return;
    }
    spamState.lastFindAt = now;

    if (rawFilters && typeof rawFilters === 'object') {
      spamState.lastFilters = sanitizeFilters(rawFilters);
    }

    leaveCurrentChat(socket, true);
    findMatchFor(socket, ip, spamState.lastFilters);
  });

  socket.on('report', (payload = {}) => {
    const now = Date.now();
    if (now - spamState.lastReportAt < LIMITS.REPORT_COOLDOWN_MS) return;
    spamState.lastReportAt = now;

    const chat = activeChats.get(socket.id);
    if (!chat) return;

    const reason = typeof payload.reason === 'string'
      ? payload.reason.trim().slice(0, 60)
      : 'other';

    const { partnerId, partnerIp } = chat;
    // Блокируем пару на 1 час, чтобы не прилетало обратно
    blockPair(socket.id, ip, partnerId, partnerIp);

    const prevReports = (reportsByIp.get(partnerIp) || 0) + 1;
    reportsByIp.set(partnerIp, prevReports);
    console.log(`[REPORT] reason=${reason} targetIp=${partnerIp} count=${prevReports}`);

    // Разрываем диалог и сразу запускаем авто-скип в новый поиск
    leaveCurrentChat(socket, true);
    socket.emit('reported');
    findMatchFor(socket, ip, spamState.lastFilters);
  });

  socket.on('message', (payload = {}) => {
    const chat = activeChats.get(socket.id);
    if (!chat) return;

    const now = Date.now();
    if (now - spamState.lastMsgAt < LIMITS.MSG_COOLDOWN_MS) {
      socket.emit('rate_limit', 'Сбавь темп — сообщения отправляются слишком часто.');
      return;
    }

    spamState.msgTimestamps = spamState.msgTimestamps.filter((t) => now - t < 10000);
    if (spamState.msgTimestamps.length >= LIMITS.MAX_MSG_PER_10S) {
      socket.emit('rate_limit', 'Лимит сообщений: подожди пару секунд.');
      return;
    }

    const text = typeof payload.text === 'string'
      ? payload.text.trim().slice(0, LIMITS.MAX_TEXT_LEN)
      : '';
    const mediaUrl = typeof payload.mediaUrl === 'string' && payload.mediaUrl.startsWith('/uploads/')
      ? payload.mediaUrl
      : null;
    const mediaType = payload.mediaType === 'video' ? 'video' : (mediaUrl ? 'image' : null);

    if (!text && !mediaUrl) return;

    spamState.lastMsgAt = now;
    spamState.msgTimestamps.push(now);

    if (mediaUrl) {
      const files = roomFiles.get(chat.roomId);
      if (files) files.add(path.basename(mediaUrl));
    }

    socket.to(chat.roomId).emit('message', {
      text,
      mediaUrl,
      mediaType,
      time: now,
    });
  });

  socket.on('typing', (isTyping) => {
    const chat = activeChats.get(socket.id);
    if (!chat) return;
    const now = Date.now();
    if (now - spamState.lastTypingAt < 250) return;
    spamState.lastTypingAt = now;
    socket.to(chat.roomId).emit('typing', Boolean(isTyping));
  });

  socket.on('leave', () => {
    leaveCurrentChat(socket, true);
    socket.emit('left');
  });

  socket.on('disconnect', () => {
    const c = (ipSockets.get(ip) || 1) - 1;
    if (c <= 0) ipSockets.delete(ip);
    else ipSockets.set(ip, c);

    leaveCurrentChat(socket, true);
    setTimeout(broadcastOnline, 100);
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Лесалим запущен на порту ${PORT}`);
});
