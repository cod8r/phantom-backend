const express    = require('express');
const http       = require('http');
const { Server } = require('socket.io');
const rateLimit  = require('express-rate-limit');
const { v4: uuid } = require('uuid');
const cors       = require('cors');

const PORT         = process.env.PORT || 3001;
const FRONTEND_URL = process.env.FRONTEND_URL || '*';

const app        = express();
const httpServer = http.createServer(app);

/* ── CORS ── */
app.use(cors({ origin: FRONTEND_URL, methods: ['GET','POST'] }));
app.use(express.json({ limit: '10kb' }));
app.set('trust proxy', 1);

/* ── HTTP Rate Limit ── */
app.use('/api/', rateLimit({ windowMs: 60_000, max: 60, standardHeaders: true, legacyHeaders: false }));

/* ── Socket.io ── */
const io = new Server(httpServer, {
  cors: { origin: FRONTEND_URL, methods: ['GET','POST'] },
  maxHttpBufferSize: 1e4
});

/* ── RAM yaddaş (DB yox) ──
   rooms: Map<roomId, { users: Map<socketId,{sid,alias}>, messages:[] }>
   Otaq boşaldıqda avtomatik silinir — heç bir iz qalmır.          */
const rooms = new Map();

/* ── Socket Rate Limit: IP başına san/5 msg ── */
const rates = new Map();
function allowMsg(ip) {
  const now = Date.now();
  const e   = rates.get(ip);
  if (!e || now > e.r) { rates.set(ip, { n: 1, r: now + 1000 }); return true; }
  if (e.n >= 5) return false;
  e.n++; return true;
}

/* ── XSS təmizliyi ── */
function clean(t) {
  if (typeof t !== 'string') return '';
  return t.slice(0, 1000)
    .replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;')
    .replace(/"/g,'&quot;').replace(/'/g,'&#x27;').trim();
}
function cleanRoom(id) {
  if (typeof id !== 'string') return null;
  const c = id.replace(/[^A-Z0-9]/g,'').slice(0, 20);
  return c.length >= 3 ? c : null;
}

/* ── Anonim ləqəb generatoru ── */
const ADJ = ['Phantom','Silent','Shadow','Cipher','Onyx','Echo','Ghost','Neon','Void','Arcane','Blaze','Frost','Storm','Rogue','Flux'];
const NUN = ['Fox','Wolf','Raven','Lynx','Hawk','Viper','Falcon','Tiger','Cobra','Eagle','Drake','Orca','Puma','Kite','Bear'];
const genAlias = () => ADJ[Math.random()*ADJ.length|0] + NUN[Math.random()*NUN.length|0] + ((Math.random()*900|0)+100);

/* ── REST ── */
app.get('/api/health', (_, res) => res.json({ ok: true, rooms: rooms.size, ts: Date.now() }));
app.get('/api/room/:id', (req, res) => {
  const id = cleanRoom(req.params.id?.toUpperCase());
  if (!id) return res.status(400).json({ error: 'Yanlış ID' });
  const r = rooms.get(id);
  res.json({ exists: !!r, users: r ? r.users.size : 0 });
});

/* ── Socket bağlantısı ── */
io.on('connection', socket => {
  const ip    = (socket.handshake.headers['x-forwarded-for'] || socket.handshake.address || '').split(',')[0].trim();
  const sid   = uuid();
  const alias = genAlias();

  socket.emit('session', { sid, alias });

  /* Otağa qoşul */
  socket.on('join', data => {
    const roomId = cleanRoom(String(data?.roomId||'').toUpperCase());
    if (!roomId) { socket.emit('err', { msg: 'Yanlış otaq ID-si. Min 3 simvol.' }); return; }

    // Köhnə otaqdan çıx
    [...socket.rooms].filter(r => r !== socket.id).forEach(r => doLeave(socket, r, alias));

    if (!rooms.has(roomId)) rooms.set(roomId, { users: new Map(), messages: [] });
    const room = rooms.get(roomId);
    room.users.set(socket.id, { sid, alias });
    socket.join(roomId);

    // Son 50 mesajı göndər
    socket.emit('history', { messages: room.messages.slice(-50) });
    socket.emit('joined',  { roomId, alias, count: room.users.size });

    // Sistem bildirişi
    const sys = { id: uuid(), type:'sys', text:`${alias} qoşuldu`, ts: Date.now() };
    room.messages.push(sys);
    io.to(roomId).emit('sys', sys);
    io.to(roomId).emit('count', { count: room.users.size });
  });

  /* Mesaj */
  socket.on('msg', data => {
    if (!allowMsg(ip)) { socket.emit('err', { msg:'Çox sürətli yazırsınız!', type:'rate' }); return; }
    const roomId = cleanRoom(String(data?.roomId||'').toUpperCase());
    if (!roomId || !rooms.has(roomId)) { socket.emit('err', { msg:'Otaq tapılmadı.' }); return; }
    const room = rooms.get(roomId);
    if (!room.users.has(socket.id)) { socket.emit('err', { msg:'Bu otaqda deyilsiniz.' }); return; }
    const text = clean(data?.text);
    if (!text) { socket.emit('err', { msg:'Mesaj boş ola bilməz.' }); return; }

    const msg = { id: uuid(), type:'msg', sid, alias, text, ts: Date.now() };
    room.messages.push(msg);
    if (room.messages.length > 200) room.messages.shift();
    io.to(roomId).emit('msg', msg);
  });

  /* Yazır indikatoru */
  socket.on('typing', data => {
    const roomId = cleanRoom(String(data?.roomId||'').toUpperCase());
    if (roomId) socket.to(roomId).emit('typing', { alias, on: !!data?.on });
  });

  /* Bağlantı kəsildi */
  socket.on('disconnect', () => {
    [...socket.rooms].filter(r => r !== socket.id).forEach(r => doLeave(socket, r, alias));
  });
});

function doLeave(socket, roomId, alias) {
  const room = rooms.get(roomId);
  if (!room) return;
  room.users.delete(socket.id);
  if (room.users.size === 0) {
    rooms.delete(roomId);                                  // Boş otaq — tamamilə silinir
    console.log(`[x] Otaq silindi: ${roomId}`);
  } else {
    const sys = { id: uuid(), type:'sys', text:`${alias} ayrıldı`, ts: Date.now() };
    room.messages.push(sys);
    io.to(roomId).emit('sys', sys);
    io.to(roomId).emit('count', { count: room.users.size });
  }
}

httpServer.listen(PORT, () => console.log(`✓ Phantom Chat backend — port ${PORT}`));
