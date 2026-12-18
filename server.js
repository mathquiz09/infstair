// 무한 계단 서버: 정적 파일(index.html) + 실시간 랭킹 + PVP(랜덤/방이름) 매칭
// 실행: npm install && node server.js  →  http://localhost:3000
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const DATA = path.join(__dirname, 'ranking.json');

let scores = {};                       // id -> { name, best }
try { scores = JSON.parse(fs.readFileSync(DATA, 'utf8')); } catch (e) {}
let dirty = false, topDirty = true;
setInterval(() => { if (dirty) { dirty = false; fs.writeFile(DATA, JSON.stringify(scores), () => {}); } }, 5000);

const clean = (s, n = 12) => String(s == null ? '' : s).replace(/[<>\u0000-\u001f]/g, '').trim().slice(0, n);

const server = http.createServer((req, res) => {
  const u = req.url.split('?')[0];
  if (u === '/' || u === '/index.html') {
    fs.readFile(path.join(__dirname, 'index.html'), (err, b) => {
      if (err) { res.writeHead(500); return res.end('index.html not found'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' }); res.end(b);
    });
  } else { res.writeHead(404); res.end('not found'); }
});

const wss = new WebSocketServer({ server, maxPayload: 2048 });
const clients = new Set();
let queue = null;                      // 랜덤 매칭 대기자
const rooms = new Map();               // 방이름 -> 대기자
const send = (c, o) => { if (c && c.ws.readyState === 1) c.ws.send(JSON.stringify(o)); };

function topList() {
  const live = new Set();
  for (const c of clients) if (c.id && !c.dead) live.add(c.id);
  return Object.entries(scores).filter(([, s]) => s.best > 0)
    .sort((a, b) => b[1].best - a[1].best).slice(0, 10)
    .map(([id, s]) => ({ name: s.name, score: s.best, live: live.has(id) }));
}
setInterval(() => {                    // 랭킹 실시간 전송(변경 시)
  const now = Date.now();
  for (const c of clients) if (!c.dead && !c.match && now - c.lastT > 8000) { c.dead = true; topDirty = true; }
  if (!topDirty) return; topDirty = false;
  const m = JSON.stringify({ t: 'top', list: topList() });
  for (const c of clients) if (c.ws.readyState === 1) c.ws.send(m);
}, 400);

function bump(c, s) { const e = scores[c.id]; if (e && s > e.best) { e.best = s; dirty = true; topDirty = true; } }
function leaveWait(c) {
  if (queue === c) queue = null;
  if (c.waitRoom && rooms.get(c.waitRoom) === c) rooms.delete(c.waitRoom);
  c.waitRoom = null;
}
function startMatch(a, b) {
  const M = { p: [a, b], score: [0, 0], dead: [false, false], over: false, rematch: [false, false] };
  a.match = b.match = M; a.side = 0; b.side = 1; a.waitRoom = b.waitRoom = null;
  const seed = 1 + Math.floor(Math.random() * 2147483646);
  send(a, { t: 'match', seed, opp: b.name, oppGender: b.gender || 'm' }); send(b, { t: 'match', seed, opp: a.name, oppGender: a.gender || 'm' });
}
function finish(M, w, reason) {
  M.over = true;
  M.p.forEach((pl, k) => {
    send(pl, { t: 'end', result: w === -1 ? 'draw' : (w === k ? 'win' : 'lose'), you: M.score[k], opp: M.score[1 - k], reason });
  });
}
function matchScore(c, s, dead) {
  const M = c.match; if (!M || M.over) return;
  const i = c.side, j = 1 - i;
  M.score[i] = s; M.dead[i] = dead;
  send(M.p[j], { t: 'opp', score: s, dead, gender: c.gender || 'm' });
  if (M.dead[0] && M.dead[1]) finish(M, M.score[0] > M.score[1] ? 0 : M.score[1] > M.score[0] ? 1 : -1, 'both');
  else if (M.dead[j] && !M.dead[i] && s > M.score[j]) finish(M, i, 'passed');   // 살아있는 쪽이 먼저 탈락한 상대 기록을 넘김
  else if (M.dead[i] && !M.dead[j] && M.score[j] > s) finish(M, j, 'passed');   // 탈락했는데 상대가 이미 더 높음
}
function forfeit(c) { if (c.match && !c.match.over) finish(c.match, 1 - c.side, 'left'); c.match = null; }

wss.on('connection', ws => {
  const c = { ws, id: null, name: 'player', gender: 'm', score: 0, lastT: Date.now(), dead: true, match: null, side: 0, waitRoom: null };
  clients.add(c);
  send(c, { t: 'top', list: topList() });
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    const now = Date.now();
    switch (m.t) {
      case 'hello': case 'name': {
        if (m.t === 'hello') c.id = clean(m.id, 40) || null;
        c.name = clean(m.name) || 'player';
        if (m.gender === 'f' || m.gender === 'a' || m.gender === 'm') c.gender = m.gender;
        if (c.id) { if (!scores[c.id]) scores[c.id] = { name: c.name, best: 0 }; else scores[c.id].name = c.name; dirty = topDirty = true; }
        break; }
      case 'score': {
        if (!c.id) return;
        const s = Math.floor(+m.score); if (!(s >= 0 && s < 1e6)) return;
        if (c.dead) { if (s > Math.max(800, c.score + 5)) return; }                       // 새 판(엘리베이터 포함) 또는 부활
        else if (s > c.score + Math.ceil(60 * (now - c.lastT) / 1000) + 800) return;       // 비정상적인 급상승 무시
        if (c.dead) topDirty = true;
        c.dead = false; c.score = s; c.lastT = now;
        bump(c, s); matchScore(c, s, false); break; }
      case 'dead': {
        if (!c.id) return;
        const s = Math.min(Math.max(0, Math.floor(+m.score) || 0), c.score + 5);
        c.dead = true; c.score = s; c.lastT = now; topDirty = true;
        bump(c, s); matchScore(c, s, true); break; }
      case 'pvp_random': {
        if (!c.id) return; leaveWait(c); forfeit(c);
        if (queue && queue !== c && queue.ws.readyState === 1) { const q = queue; queue = null; startMatch(q, c); }
        else { queue = c; send(c, { t: 'wait', room: null }); }
        break; }
      case 'pvp_room': {
        if (!c.id) return; const room = clean(m.room, 20); if (!room) return;
        leaveWait(c); forfeit(c);
        const w = rooms.get(room);
        if (w && w !== c && w.ws.readyState === 1) { rooms.delete(room); startMatch(w, c); }
        else { rooms.set(room, c); c.waitRoom = room; send(c, { t: 'wait', room }); }
        break; }
      case 'pvp_rematch': {
        const M = c.match; if (!M || !M.over) break;
        M.rematch[c.side] = true;
        M.p.forEach((pl, i) => send(pl, { t: 'rematch_wait', mine: M.rematch[i], other: M.rematch[1-i] }));
        if (M.rematch[0] && M.rematch[1] && M.p.every(pl => pl.ws.readyState === 1)) startMatch(M.p[0], M.p[1]);
        break; }
      case 'pvp_cancel': leaveWait(c); forfeit(c); c.match = null; break;
    }
  });
  ws.on('close', () => { clients.delete(c); leaveWait(c); forfeit(c); topDirty = true; });
});

server.listen(PORT, () => console.log('무한 계단 서버 실행 중 → http://localhost:' + PORT));
