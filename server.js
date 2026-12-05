'use strict';
// Secret Deal — сервер. Вся раздача происходит здесь, в памяти сервера.
// Каждому игроку отправляются только его собственные 4 карты.
// Организатор получает ровно столько же информации, сколько любой другой игрок.

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 6;
const MIN_PLAYERS = 5;
const CARDS_PER_TYPE = 12;
const CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

const rooms = new Map();

// ---------- HTTP ----------
const indexHtml = () => fs.readFileSync(path.join(__dirname, 'index.html'));

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/' || url === '/index.html') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(indexHtml());
  } else if (url === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('Not found');
  }
});

// ---------- Утилиты ----------
function randomCode() {
  let code;
  do {
    code = Array.from({ length: 5 }, () => CODE_ALPHABET[crypto.randomInt(CODE_ALPHABET.length)]).join('');
  } while (rooms.has(code));
  return code;
}

// Криптостойкое перемешивание (Фишер — Йейтс)
function shuffle(arr) {
  const a = arr.slice();
  for (let i = a.length - 1; i > 0; i--) {
    const j = crypto.randomInt(i + 1);
    [a[i], a[j]] = [a[j], a[i]];
  }
  return a;
}

function emptyCards() {
  const mk = () => Array.from({ length: CARDS_PER_TYPE }, () => ({ name: '', img: '' }));
  return { characters: mk(), secrets: mk() };
}

function cleanName(s, max) {
  return String(s == null ? '' : s).replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, max);
}

function normalizeCards(input) {
  const out = emptyCards();
  for (const key of ['characters', 'secrets']) {
    const list = input && Array.isArray(input[key]) ? input[key] : [];
    for (let i = 0; i < CARDS_PER_TYPE; i++) {
      const c = list[i] || {};
      const img = typeof c.img === 'string' && c.img.startsWith('data:image/') && c.img.length <= 600000 ? c.img : '';
      out[key][i] = { name: cleanName(c.name, 60), img };
    }
  }
  return out;
}

function cardsReady(room) {
  const filled = (list) => list.filter((c) => c.name).length;
  return { characters: filled(room.cards.characters), secrets: filled(room.cards.secrets) };
}

// ---------- Отправка данных ----------
function send(ws, msg) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(msg));
}

// Персональное представление комнаты: ничего лишнего о чужих картах.
function viewFor(room, p) {
  return {
    code: room.code,
    state: room.state,
    isHost: p.token === room.hostToken,
    you: p.name,
    players: [...room.players.values()].map((x) => ({
      name: x.name,
      host: x.token === room.hostToken,
      online: !!x.ws,
      picked: !!x.pick,
    })),
    ready: cardsReady(room),
    deal: room.state === 'dealt' ? room.deal.get(p.token) || null : null,
    pick: room.state === 'dealt' ? p.pick : null,
    min: MIN_PLAYERS,
    max: MAX_PLAYERS,
  };
}

function sendState(room, p) {
  send(p.ws, { type: 'state', view: viewFor(room, p) });
}

function broadcast(room) {
  for (const p of room.players.values()) sendState(room, p);
}

function sendPool(room, p) {
  if (room.state === 'dealt') send(p.ws, { type: 'pool', pool: room.cards });
}

function sendDraft(room, p) {
  if (p.token === room.hostToken && room.state === 'lobby') send(p.ws, { type: 'cards', cards: room.cards });
}

// ---------- Логика ----------
function startDeal(room) {
  const chars = shuffle([...Array(CARDS_PER_TYPE).keys()]);
  const secrets = shuffle([...Array(CARDS_PER_TYPE).keys()]);
  room.deal = new Map();
  let i = 0;
  for (const p of room.players.values()) {
    room.deal.set(p.token, {
      characters: chars.slice(i * 2, i * 2 + 2),
      secrets: secrets.slice(i * 2, i * 2 + 2),
    });
    p.pick = null;
    i++;
  }
  room.state = 'dealt';
}

function resetGame(room) {
  room.state = 'lobby';
  room.deal = new Map();
  for (const p of room.players.values()) p.pick = null;
}

function handle(ws, msg) {
  const room = ws.roomCode ? rooms.get(ws.roomCode) : null;
  const me = room ? room.players.get(ws.token) : null;
  const fail = (message) => send(ws, { type: 'error', message });

  switch (msg.type) {
    case 'create': {
      const name = cleanName(msg.name, 24);
      if (!name) return fail('Введите имя');
      const code = randomCode();
      const token = crypto.randomUUID();
      const r = {
        code,
        hostToken: token,
        state: 'lobby',
        players: new Map(),
        cards: emptyCards(),
        deal: new Map(),
        touched: Date.now(),
      };
      const p = { token, name, ws, pick: null };
      r.players.set(token, p);
      rooms.set(code, r);
      ws.roomCode = code;
      ws.token = token;
      send(ws, { type: 'joined', code, token, name });
      sendState(r, p);
      sendDraft(r, p);
      return;
    }

    case 'join': {
      const code = cleanName(msg.code, 8).toUpperCase();
      const r = rooms.get(code);
      if (!r) return fail('Комната не найдена');
      r.touched = Date.now();
      // Возвращение по токену (обновление страницы, обрыв связи)
      if (msg.token && r.players.has(msg.token)) {
        const p = r.players.get(msg.token);
        if (p.ws && p.ws !== ws) { p.ws.token = null; p.ws.roomCode = null; try { p.ws.close(); } catch (e) {} }
        p.ws = ws;
        ws.roomCode = code;
        ws.token = p.token;
        send(ws, { type: 'joined', code, token: p.token, name: p.name });
        sendPool(r, p);
        sendDraft(r, p);
        broadcast(r);
        return;
      }
      if (r.state !== 'lobby') return fail('Игра уже началась');
      if (r.players.size >= MAX_PLAYERS) return fail('В комнате уже 6 игроков');
      const name = cleanName(msg.name, 24);
      if (!name) return fail('Введите имя');
      if ([...r.players.values()].some((x) => x.name.toLowerCase() === name.toLowerCase())) {
        return fail('Такое имя уже занято в этой комнате');
      }
      const token = crypto.randomUUID();
      const p = { token, name, ws, pick: null };
      r.players.set(token, p);
      ws.roomCode = code;
      ws.token = token;
      send(ws, { type: 'joined', code, token, name });
      broadcast(r);
      return;
    }

    case 'setCards': {
      if (!room || !me || me.token !== room.hostToken) return fail('Только организатор');
      if (room.state !== 'lobby') return fail('Карты можно менять только до раздачи');
      room.cards = normalizeCards(msg.cards);
      send(ws, { type: 'saved' });
      broadcast(room);
      return;
    }

    case 'start': {
      if (!room || !me || me.token !== room.hostToken) return fail('Только организатор');
      if (room.state !== 'lobby') return;
      if (room.players.size < MIN_PLAYERS) return fail('Нужно минимум ' + MIN_PLAYERS + ' игроков');
      const ready = cardsReady(room);
      if (ready.characters < CARDS_PER_TYPE || ready.secrets < CARDS_PER_TYPE) {
        return fail('Заполните и сохраните все 12 персонажей и 12 тайн');
      }
      startDeal(room);
      for (const p of room.players.values()) sendPool(room, p);
      broadcast(room);
      return;
    }

    case 'pick': {
      if (!room || !me || room.state !== 'dealt') return;
      if (me.pick) return fail('Выбор уже сделан');
      const d = room.deal.get(me.token);
      const c = Number(msg.c);
      const s = Number(msg.s);
      if (!d || !d.characters.includes(c) || !d.secrets.includes(s)) return fail('Нельзя выбрать эту карту');
      me.pick = { c, s };
      broadcast(room);
      return;
    }

    case 'newGame': {
      if (!room || !me || me.token !== room.hostToken) return fail('Только организатор');
      resetGame(room);
      broadcast(room);
      sendDraft(room, me);
      return;
    }

    case 'leave': {
      if (!room || !me) return;
      if (me.token === room.hostToken) return; // организатор комнату не покидает
      if (room.state === 'lobby') room.players.delete(me.token);
      ws.roomCode = null;
      ws.token = null;
      broadcast(room);
      return;
    }
  }
}

// ---------- WebSocket ----------
const wss = new WebSocketServer({ server, maxPayload: 30 * 1024 * 1024 });

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', (data) => {
    let msg;
    try { msg = JSON.parse(data.toString()); } catch (e) { return; }
    if (!msg || typeof msg.type !== 'string') return;
    try { handle(ws, msg); } catch (e) { console.error(e); }
  });
  ws.on('close', () => {
    const room = ws.roomCode ? rooms.get(ws.roomCode) : null;
    const p = room && ws.token ? room.players.get(ws.token) : null;
    if (!p || p.ws !== ws) return;
    p.ws = null;
    // В лобби отключившийся игрок (не организатор) освобождает место
    if (room.state === 'lobby' && p.token !== room.hostToken) room.players.delete(p.token);
    room.touched = Date.now();
    broadcast(room);
  });
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
  // Удаляем комнаты, где никого нет больше 12 часов
  const now = Date.now();
  for (const [code, r] of rooms) {
    const anyone = [...r.players.values()].some((p) => p.ws);
    if (!anyone && now - r.touched > 12 * 3600 * 1000) rooms.delete(code);
  }
}, 30000);

server.listen(PORT, () => console.log('Secret Deal запущен: http://localhost:' + PORT));
