const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto'), WebSocket = require('ws');
const PORT = process.env.PORT || 8080, DB_FILE = path.join(__dirname, 'users.json');
let usersDB = {};
try { if (fs.existsSync(DB_FILE)) usersDB = JSON.parse(fs.readFileSync(DB_FILE, 'utf8')); } catch (e) {}
const saveDB = () => { try { fs.writeFileSync(DB_FILE, JSON.stringify(usersDB, null, 2)); } catch (e) {} };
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

function leaveQueues(c) {
  for (const m of Object.keys(queues)) {
    const i = queues[m].indexOf(c);
    if (i !== -1) { queues[m].splice(i, 1); updateQueue(m); }
  }
  if (queues.casual.length < 2 && casualTimer) { clearTimeout(casualTimer); casualTimer = null; }
}

function createMatch(mode, list) {
  const id = 'r_' + Date.now().toString(36) + Math.random().toString(36).slice(2, 5);
  const mapId = Math.floor(Math.random() * 3);
  const room = { id, mode, mapId, players: [], score: new Array(2).fill(0), round: 1, bomb: false, timeUp: 0 };

  list.forEach((c, idx) => {
    leaveQueues(c); c.roomId = id; c.team = idx % 2; c.hp = 100; c.alive = true; room.players.push(c);
  });
  rooms.set(id, room);
  const roster = room.players.map(p => ({ id: p.id, name: p.name, team: p.team, skin: p.skin, elo: p.elo }));
  room.players.forEach(p => send(p.ws, { type: 'match_found', roomId: id, mode, mapId, yourId: p.id, yourTeam: p.team, players: roster }));
}

function checkQueues() {
  while (queues['1v1'].length >= 2) createMatch('1v1', queues['1v1'].splice(0, 2));
  while (queues['2v2'].length >= 4) createMatch('2v2', queues['2v2'].splice(0, 4));
  if (queues.casual.length >= 10) {
    if (casualTimer) { clearTimeout(casualTimer); casualTimer = null; }
    createMatch('casual', queues.casual.splice(0, 10));
  } else if (queues.casual.length >= 2 && !casualTimer) {
    casualTimer = setTimeout(() => { casualTimer = null; if (queues.casual.length >= 2) createMatch('casual', queues.casual.splice(0, 10)); }, 8000);
  }
}

function nextRound(room) {
  room.round++; room.bomb = false;
  room.players.forEach(p => { p.hp = 100; p.alive = true; });
  broadcast(room, { type: 'round_start', round: room.round, score: room.score });
}

function leaveRoom(c) {
  if (!c.roomId) return;
  const room = rooms.get(c.roomId); c.roomId = null;
  if (!room) return;
  room.players = room.players.filter(p => p.id !== c.id);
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
    if (m.type === 'state') broadcast(room, { type: 'player_state', id: c.id, x: m.x, y: m.y, z: m.z, yaw: m.yaw, pitch: m.pitch, duck: !!m.duck, moving: !!m.moving, weapon: m.weapon || 1, skin: m.skin || 0 }, c.id);
    if (m.type === 'shoot') broadcast(room, { type: 'player_shoot', id: c.id, weapon: m.weapon, ox: m.ox, oy: m.oy, oz: m.oz, dx: m.dx, dy: m.dy, dz: m.dz }, c.id);
    if (m.type === 'hit') {
      const t = room.players.find(p => p.id === m.targetId);
      if (!t || !t.alive || t.team === c.team) return;
      const dmg = Math.max(1, Math.min(250, Number(m.dmg) || 0));
      t.hp -= dmg; send(t.ws, { type: 'took_damage', dmg, fromId: c.id, head: !!m.head });
      if (t.hp <= 0) {
        t.hp = 0; t.alive = false;
        broadcast(room, { type: 'player_killed', victimId: t.id, killerId: c.id, weapon: m.weapon || 'Оружие', head: !!m.head });
        if (!room.players.some(p => p.team === 1 && p.alive)) { room.score[0]++; broadcast(room, { type: 'round_end', winner: 0, reason: 'Защита уничтожена', score: room.score }); setTimeout(() => nextRound(room), 4000); }
        else if (!room.players.some(p => p.team === 0 && p.alive) && !room.bomb) { room.score[1]++; broadcast(room, { type: 'round_end', winner: 1, reason: 'Атака уничтожена', score: room.score }); setTimeout(() => nextRound(room), 4000); }
      }
    }
    if (m.type === 'time_up' && !room.bomb && room.timeUp !== room.round) {
      room.timeUp = room.round; room.score[1]++;
      broadcast(room, { type: 'round_end', winner: 1, reason: 'Время вышло', score: room.score });
      setTimeout(() => nextRound(room), 4000);
    }
    if (m.type === 'bomb_planted' && !room.bomb) { room.bomb = true; broadcast(room, { type: 'bomb_planted', x: m.x, z: m.z, site: m.site || 'A' }); }
    if (m.type === 'bomb_defused' && room.bomb) { room.bomb = false; room.score[1]++; broadcast(room, { type: 'round_end', winner: 1, reason: 'Заряд обезврежен', score: room.score }); setTimeout(() => nextRound(room), 4000); }
    if (m.type === 'bomb_exploded' && room.bomb) { room.bomb = false; room.score[0]++; broadcast(room, { type: 'round_end', winner: 0, reason: 'Заряд взорван', score: room.score }); setTimeout(() => nextRound(room), 4000); }
  });
  ws.on('close', () => { leaveQueues(c); leaveRoom(c); });
});

server.listen(PORT, () => console.log('Salt Frontier Server 24/7 запущен на порту ' + PORT));
