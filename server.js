const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto'), WebSocket = require('ws');
const PORT = process.env.PORT || 8080, DB_FILE = path.join(__dirname, 'users.json');
// Переменные окружения имеют приоритет. REST URL вашей базы выглядит как https://имя-базы.upstash.io
const UPSTASH_URL = (process.env.UPSTASH_REDIS_REST_URL || 'https://outgoing-ferret-138779' + '.upstash.io').replace(/\/+$/, '');
const UPSTASH_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || 'gQAAAAAAAh4bAAIgcDFmNzQ5ZGY2ZGM4ZDA0M2E2OTZhM2QzY2JlNmNhMjY0Yg';
const useRedis = !/^https?:\/\/upstash\.io$/.test(UPSTASH_URL);
let usersDB = {}, dbReady = false, dirty = false, saving = false, saveTimer = null;
const readFileDB = () => { try { return fs.existsSync(DB_FILE) ? JSON.parse(fs.readFileSync(DB_FILE, 'utf8')) : {}; } catch (e) { return {}; } };

async function redis(command, body) {
  const res = await fetch(UPSTASH_URL + '/' + command, { method: body === undefined ? 'GET' : 'POST', headers: { Authorization: 'Bearer ' + UPSTASH_TOKEN }, body, signal: AbortSignal.timeout(8000) });
  const data = await res.json();
  if (!res.ok || data.error || !('result' in data)) throw new Error(data.error || 'HTTP ' + res.status);
  return data.result;
}

async function loadDB() {
  if (!useRedis) {
    console.warn('ВНИМАНИЕ: не задан REST URL базы Upstash. Аккаунты пишутся в users.json и пропадут при перезапуске Render.');
    usersDB = readFileDB(); dbReady = true; return;
  }
  try {
    const stored = await redis('get/salt_users');
    usersDB = stored ? JSON.parse(stored) : readFileDB(); // пустая база: переносим старый users.json
    dbReady = true; console.log('Аккаунтов загружено из Redis: ' + Object.keys(usersDB).length);
    if (!stored && Object.keys(usersDB).length) saveDB();
  } catch (e) {
    // пока база не прочитана, ничего не записываем, чтобы не затереть аккаунты
    console.error('Upstash недоступен, повтор через 5 с:', e.message); setTimeout(loadDB, 5000);
  }
}

// записи идут по одной и объединяются, чтобы старая версия не перетёрла новую
async function flushDB() {
  clearTimeout(saveTimer); saveTimer = null;
  if (!useRedis || !dbReady || saving || !dirty) return;
  saving = true; dirty = false;
  try { await redis('set/salt_users', JSON.stringify(usersDB)); }
  catch (e) { dirty = true; console.error('Не удалось сохранить аккаунты:', e.message); }
  saving = false;
  if (dirty && !saveTimer) saveTimer = setTimeout(flushDB, 3000);
}
function saveDB() {
  if (!useRedis) { try { fs.writeFileSync(DB_FILE, JSON.stringify(usersDB, null, 2)); } catch (e) {} return; }
  dirty = true;
  if (!saveTimer) saveTimer = setTimeout(flushDB, 1000);
}
loadDB();
// Render перед перезапуском шлёт SIGTERM: дописываем несохранённое
process.on('SIGTERM', async () => { while (saving) await new Promise(r => setTimeout(r, 100)); await flushDB(); process.exit(0); });
const hashPass = (p) => crypto.createHash('sha256').update(String(p)).digest('hex');
const queues = { '1v1': [], '2v2': [], 'casual': [] }, rooms = new Map();
let nextId = 1, casualTimer = null;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' });
  res.end(JSON.stringify({ status: 'online', users: Object.keys(usersDB).length, rooms: rooms.size }));
});
const wss = new WebSocket.Server({ server });
const send = (ws, d) => { if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(d)); };
const broadcast = (room, d, skip = null) => room.players.forEach(p => { if (p.id !== skip) send(p.ws, d); });

function updateQueue(mode) {
  const needed = mode === '1v1' ? 2 : mode === '2v2' ? 4 : 10;
  queues[mode].forEach(c => send(c.ws, { type: 'queue_status', mode, found: queues[mode].length, needed, minStart: mode === 'casual' ? 2 : needed }));
}

const lobbies = new Map(), capacity = { '1v1': 2, '2v2': 4, 'casual': 10, dm: 10, gungame: 10 };
const free = room => room.mode === 'dm' || room.mode === 'gungame';
function lobbyUpdate(l) { l.players.forEach(p => send(p.ws, { type: 'private_lobby', code: l.code, host: p === l.players[0], mapId: l.mapId, mode: l.mode, allowFpv: l.allowFpv, bigMap: l.bigMap, veh: l.veh, wins: l.wins, money: l.money, players: l.players.map(x => x.name) })); }
function leaveLobby(c) {
  const l = c.lobby && lobbies.get(c.lobby); c.lobby = null;
  if (!l) return;
  l.players = l.players.filter(p => p !== c);
  if (!l.players.length) lobbies.delete(l.code); else lobbyUpdate(l);
}

function leaveQueues(c) {
  leaveLobby(c);
  for (const m of Object.keys(queues)) {
    const i = queues[m].indexOf(c);
    if (i !== -1) { queues[m].splice(i, 1); updateQueue(m); }
  }
  if (queues.casual.length < 2 && casualTimer) { clearTimeout(casualTimer); casualTimer = null; }
}

function createMatch(mode, list, chosenMap, allowFpv = true, opt = {}) {
  const set = { bigMap: opt.bigMap !== false, veh: opt.veh !== false && mode !== 'gungame', wins: opt.wins, money: opt.money };
  if (mode === 'gungame') allowFpv = false;
  const id = 'r_' + Date.now().toString(36) + Math.random().toString(36).slice(2, 5);
  const mapId = chosenMap ?? Math.floor(Math.random() * 7);
  const room = { id, mode, mapId, allowFpv, players: [], score: new Array(2).fill(0), round: 1, bomb: false, veh: {}, ...{ set } };

  list.forEach((c, idx) => {
    leaveQueues(c); c.roomId = id; c.team = idx % 2; c.frags = 0; c.hp = 100; c.alive = true; room.players.push(c);
  });
  rooms.set(id, room);
  const roster = room.players.map(p => ({ id: p.id, name: p.name, team: p.team, skin: p.skin, elo: p.elo }));
  room.players.forEach(p => send(p.ws, { type: 'match_found', roomId: id, mode, mapId, allowFpv, ...set, isPrivate: !!opt.code, yourId: p.id, yourTeam: p.team, players: roster }));
}

const casualMode = () => ['casual', 'dm', 'gungame'][crypto.randomInt(3)];
function checkQueues() {
  while (queues['1v1'].length >= 2) createMatch('1v1', queues['1v1'].splice(0, 2));
  while (queues['2v2'].length >= 4) createMatch('2v2', queues['2v2'].splice(0, 4));
  if (queues.casual.length >= 10) {
    if (casualTimer) { clearTimeout(casualTimer); casualTimer = null; }
    createMatch(casualMode(), queues.casual.splice(0, 10));
  } else if (queues.casual.length >= 2 && !casualTimer) {
    casualTimer = setTimeout(() => { casualTimer = null; if (queues.casual.length >= 2) createMatch(casualMode(), queues.casual.splice(0, 10)); }, 8000);
  }
}

function nextRound(room) {
  room.round++; room.bomb = false; room.veh = {};
  room.players.forEach(p => { p.hp = 100; p.alive = true; });
  broadcast(room, { type: 'round_start', round: room.round, score: room.score });
}

function roundEnd(room, winner, reason) {
  room.score[winner]++;
  broadcast(room, { type: 'round_end', winner, reason, score: room.score });
  if (room.set.wins && room.score[winner] >= room.set.wins) { broadcast(room, { type: 'match_over', reason: 'Набрано нужное число побед', score: room.score }); rooms.delete(room.id); return; }
  setTimeout(() => { if (rooms.has(room.id)) nextRound(room); }, 4000);
}
const seats = (room, i) => broadcast(room, { type: 'veh_seats', i, drv: room.veh[i].drv, pas: room.veh[i].pas });
function unseat(room, id) { for (const [i, v] of Object.entries(room.veh)) if (v.drv === id || v.pas === id) { if (v.drv === id) v.drv = 0; else v.pas = 0; seats(room, +i); } }

function leaveRoom(c) {
  if (!c.roomId) return;
  const room = rooms.get(c.roomId); c.roomId = null;
  if (!room) return;
  room.players = room.players.filter(p => p.id !== c.id); unseat(room, c.id);
  broadcast(room, { type: 'player_left', id: c.id, name: c.name });
  if (!room.players.some(p => p.team === 0) || !room.players.some(p => p.team === 1)) {
    broadcast(room, { type: 'match_over', reason: 'Противники покинули матч', score: room.score });
    rooms.delete(room.id);
  }
}

wss.on('connection', (ws) => {
  const c = { id: nextId++, ws, user: null, name: 'Гость_' + Math.floor(100 + Math.random() * 900), roomId: null, team: 0, hp: 100, alive: true, skin: 0, elo: 1000 };
  send(ws, { type: 'welcome', id: c.id });

  ws.on('message', (raw) => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!dbReady && ['register', 'login', 'sync_profile', 'get_leaderboard'].includes(m.type)) return send(ws, { type: 'auth_error', message: 'База аккаунтов ещё загружается, повторите через несколько секунд' });
    if (m.type === 'register') {
      const login = String(m.login || '').trim().toLowerCase(), pass = String(m.password || '');
      if (login.length < 3 || pass.length < 4) return send(ws, { type: 'auth_error', message: 'Логин от 3 символов, пароль от 4' });
      if (usersDB[login]) return send(ws, { type: 'auth_error', message: 'Логин уже занят' });
      const profile = m.profile || { credits: 2500, inventory: [], matches: 0, wins: 0, kills: 0, mvp: 0, elo: 1000 };
      usersDB[login] = { displayName: String(m.login).trim().slice(0, 18), passHash: hashPass(pass), profile };
      saveDB(); c.user = login; c.name = usersDB[login].displayName; c.elo = profile.elo || 1000;
      return send(ws, { type: 'auth_success', login: c.name, profile });
    }
    if (m.type === 'login') {
      const login = String(m.login || '').trim().toLowerCase(), u = usersDB[login];
      if (!u || u.passHash !== hashPass(m.password)) return send(ws, { type: 'auth_error', message: 'Неверный логин или пароль' });
      c.user = login; c.name = u.displayName; c.elo = u.profile.elo || 1000;
      return send(ws, { type: 'auth_success', login: c.name, profile: u.profile });
    }
    if (m.type === 'sync_profile' && c.user && usersDB[c.user]) {
      usersDB[c.user].profile = m.profile; c.elo = m.profile.elo || 1000; return saveDB();
    }
    if (m.type === 'create_private' || m.type === 'join_private') {
      leaveQueues(c); leaveRoom(c);
      if (m.name && !c.user) c.name = String(m.name).slice(0, 18);
      c.skin = Number(m.skin) || 0;
      let l;
      if (m.type === 'create_private') {
        if (lobbies.size >= 5000) return send(ws, { type: 'private_error', message: 'Нет свободных комнат' });
        let code; do { code = String(crypto.randomInt(1000, 10000)); } while (lobbies.has(code));
        l = { code, players: [], mapId: 0, mode: '1v1', allowFpv: true, bigMap: true, veh: true, wins: 8, money: 800 }; lobbies.set(code, l);
      } else {
        const now = Date.now(); if (now - (c.lastJoin || 0) < 1000) return send(ws, { type: 'private_error', message: 'Подождите секунду' });
        c.lastJoin = now; l = lobbies.get(String(m.code));
        if (!l) return send(ws, { type: 'private_error', message: 'Комната не найдена' });
        if (l.players.length >= capacity[l.mode]) return send(ws, { type: 'private_error', message: 'Комната заполнена' });
      }
      l.players.push(c); c.lobby = l.code; return lobbyUpdate(l);
    }
    if (m.type === 'private_settings' || m.type === 'start_private') {
      const l = c.lobby && lobbies.get(c.lobby);
      if (!l || l.players[0] !== c) return;
      if (m.type === 'private_settings') {
        if (typeof m.allowFpv === 'boolean') l.allowFpv = m.allowFpv;
        if ([0, 1, 2, 3, 4, 5, 6].includes(m.mapId)) l.mapId = m.mapId;
        if (Object.hasOwn(capacity, m.mode) && l.players.length <= capacity[m.mode]) l.mode = m.mode;
        for (const k of ['bigMap', 'veh']) if (typeof m[k] === 'boolean') l[k] = m[k];
        if ([3, 5, 8].includes(m.wins)) l.wins = m.wins;
        if ([800, 3000, 10000].includes(m.money)) l.money = m.money;
        return lobbyUpdate(l);
      }
      if (l.players.length < 2) return send(ws, { type: 'private_error', message: 'Нужно минимум 2 игрока' });
      lobbies.delete(l.code);
      return createMatch(l.mode, [...l.players], l.mapId, l.allowFpv, l);
    }
    if (m.type === 'get_leaderboard') {
      const top = Object.values(usersDB).map(u => ({ name: u.displayName, elo: Number(u.profile?.elo) || 1000, kills: Number(u.profile?.kills) || 0 }))
        .sort((a, b) => b.elo - a.elo || b.kills - a.kills).slice(0, 10);
      return send(ws, { type: 'leaderboard', top });
    }
    if (m.type === 'find_match') {
      leaveQueues(c); leaveRoom(c);
      const mode = queues[m.mode] ? m.mode : 'casual';
      if (m.name && !c.user) c.name = String(m.name).slice(0, 18);
      c.skin = Number(m.skin) || 0; queues[mode].push(c); updateQueue(mode); return checkQueues();
    }
    if (m.type === 'cancel_queue') { leaveQueues(c); return send(ws, { type: 'queue_cancelled' }); }
    if (m.type === 'leave_match') return leaveRoom(c);

    const room = c.roomId ? rooms.get(c.roomId) : null;
    if (!room) return;
    if (m.type === 'radio_msg' && [0, 1, 2, 3, 4].includes(m.i) && Date.now() - (c.lastRadio || 0) > 1000) {
      c.lastRadio = Date.now();
      room.players.forEach(p => { if (p !== c && p.team === c.team) send(p.ws, { type: 'radio_msg', id: c.id, i: m.i }); });
    }
    if (m.type === 'hp') broadcast(room, { type: 'hp', id: c.id, hp: Math.max(0, Math.min(100, Number(m.hp) || 0)) }, c.id);
    if (m.type === 'time_up' && !free(room) && !room.bomb && room.timeUp !== room.round) {
      room.timeUp = room.round; roundEnd(room, 1, 'Время вышло');
    }
    // техника: сиденья, движение, здоровье
    if (String(m.type).startsWith('veh_')) {
      const i = m.i;
      if (!room.set.veh || !room.set.bigMap || ![0, 1, 2, 3].includes(i)) return;
      const v = room.veh[i] || (room.veh[i] = { drv: 0, pas: 0, hp: i % 2 ? 150 : 80 });
      if (m.type === 'veh_seat') {
        if (!m.on) return unseat(room, c.id);
        if (!c.alive || v.hp <= 0 || c.team !== (i >> 1)) return;
        const seat = !v.drv ? 'drv' : !v.pas ? 'pas' : null;
        if (!seat) return;
        unseat(room, c.id); v[seat] = c.id; send(c.ws, { type: 'veh_grant', i, seat }); return seats(room, i);
      }
      if (v.hp <= 0) return;
      if (m.type === 'veh_hit') {
        const dmg = Number(m.dmg);
        if (!(dmg > 0)) return;
        v.hp -= Math.min(120, dmg);
        return broadcast(room, v.hp > 0 ? { type: 'veh_hp', i, hp: v.hp } : { type: 'veh_boom', i });
      }
      if (v.drv !== c.id) return;
      if (m.type === 'veh_state' && ['x', 'y', 'z', 'yaw', 'speed', 'aimYaw', 'aimPitch'].every(k => Number.isFinite(m[k]))) broadcast(room, m, c.id);
      if (m.type === 'veh_smoke') broadcast(room, { type: 'veh_smoke', i }, c.id);
      if (m.type === 'veh_shot' && Array.isArray(m.at) && m.at.length === 3 && m.at.every(Number.isFinite)) broadcast(room, { type: 'veh_shot', i, at: m.at }, c.id);
      return;
    }
    // FPV-дроны: полёт, взрыв и попадания по дрону
    if (m.type === 'fpv_state' || m.type === 'fpv_boom' || m.type === 'fpv_hit') {
      if (!room.allowFpv) return;
      const finite = (...v) => v.every(Number.isFinite), now = Date.now();
      if (m.type === 'fpv_state') {
        if (!c.alive || now - (c.lastFpv || 0) < 40 || !finite(m.x, m.y, m.z, m.yaw, m.pitch, m.roll)) return;
        c.lastFpv = now;
        broadcast(room, { type: 'fpv_state', id: c.id, x: m.x, y: m.y, z: m.z, yaw: m.yaw, pitch: m.pitch, roll: m.roll, skin: [0, 1, 2, 3, 4, 5].includes(m.skin) ? m.skin : 0 }, c.id);
      } else if (m.type === 'fpv_boom') {
        // взрыв принимается только после недавнего полёта и один раз
        if (now - (c.lastFpv || 0) > 1500 || !finite(m.x, m.y, m.z)) return;
        c.lastFpv = 0;
        broadcast(room, { type: 'fpv_boom', id: c.id, x: m.x, y: m.y, z: m.z }, c.id);
      } else {
        const t = room.players.find(p => p.id === m.targetId);
        if (!t || t.team === c.team || !c.alive || now - (c.lastFpvHit || 0) < 60) return;
        c.lastFpvHit = now;
        send(t.ws, { type: 'fpv_hit', fromId: c.id, dmg: Math.max(1, Math.min(25, Number(m.dmg) || 10)) });
      }
      return;
    }
    if (m.type === 'state') broadcast(room, { type: 'player_state', id: c.id, x: m.x, y: m.y, z: m.z, yaw: m.yaw, pitch: m.pitch, duck: !!m.duck, moving: !!m.moving, weapon: m.weapon || 1, skin: m.skin || 0 }, c.id);
    if (m.type === 'shoot') broadcast(room, { type: 'player_shoot', id: c.id, weapon: m.weapon, ox: m.ox, oy: m.oy, oz: m.oz, dx: m.dx, dy: m.dy, dz: m.dz }, c.id);
    if (m.type === 'hit') {
      const t = room.players.find(p => p.id === m.targetId);
      if (!t || t === c || !t.alive || (t.team === c.team && !free(room))) return;
      const dmg = Math.max(1, Math.min(250, Number(m.dmg) || 0));
      t.hp -= dmg; send(t.ws, { type: 'took_damage', dmg, fromId: c.id, head: !!m.head });
      if (t.hp <= 0) {
        t.hp = 0; t.alive = false;
        broadcast(room, { type: 'player_killed', victimId: t.id, killerId: c.id, weapon: m.weapon || 'Оружие', head: !!m.head });
        unseat(room, t.id);
        if (free(room)) {
          c.frags = (c.frags || 0) + 1;
          if (c.frags >= (room.mode === 'dm' ? 20 : 10)) { broadcast(room, { type: 'match_over', reason: 'Победил ' + c.name, score: room.score }); room.players.forEach(p => { p.frags = 0; }); rooms.delete(room.id); return; }
          setTimeout(() => { if (!rooms.has(room.id)) return; t.hp = 100; t.alive = true; room.players.forEach(p => send(p.ws, { type: 'respawn', id: t.id, self: p === t })); }, 3000);
        }
        else if (!room.players.some(p => p.team === 1 && p.alive)) roundEnd(room, 0, 'Защита уничтожена');
        else if (!room.players.some(p => p.team === 0 && p.alive) && !room.bomb) roundEnd(room, 1, 'Атака уничтожена');
      }
    }
    if (m.type === 'bomb_planted' && !room.bomb) { room.bomb = true; broadcast(room, { type: 'bomb_planted', x: m.x, z: m.z, site: m.site || 'A' }); }
    if (m.type === 'bomb_defused' && room.bomb) { room.bomb = false; roundEnd(room, 1, 'Заряд обезврежен'); }
    if (m.type === 'bomb_exploded' && room.bomb) { room.bomb = false; roundEnd(room, 0, 'Заряд взорван'); }
  });
  ws.on('close', () => { leaveQueues(c); leaveRoom(c); });
});

server.listen(PORT, () => console.log('Salt Frontier Server 24/7 запущен на порту ' + PORT));
