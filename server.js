// 무한 계단 서버: 정적 파일(index.html) + 실시간 랭킹(계단/200타임) + PVP(1:1, 4인전; 랜덤/방이름)
// 실행: npm install && node server.js  →  http://localhost:3000
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const DATA = path.join(__dirname, 'ranking.json');

// ───────── 랭킹 저장 (서버를 껐다 켜도 유지) ─────────
let scores = {};                       // id -> { name, best(최고 계단), time(200타임 최고 기록 ms) }
try { scores = JSON.parse(fs.readFileSync(DATA, 'utf8')); }
catch (e) { if (e.code !== 'ENOENT') { console.error('ranking.json 읽기 실패:', e.message); try { fs.copyFileSync(DATA, DATA + '.broken'); } catch (_) {} } }
let saveT = null, topDirty = true;
function saveNow() { try { fs.writeFileSync(DATA + '.tmp', JSON.stringify(scores)); fs.renameSync(DATA + '.tmp', DATA); } catch (e) { console.error('저장 실패:', e.message); } }
function save() { topDirty = true; if (!saveT) saveT = setTimeout(() => { saveT = null; saveNow(); }, 800); }
for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, () => { saveNow(); process.exit(0); });
process.on('exit', saveNow);

const stairsSorted = () => Object.entries(scores).filter(([, s]) => s.best > 0).sort((a, b) => b[1].best - a[1].best);
const timeSorted = () => Object.entries(scores).filter(([, s]) => s.time > 0).sort((a, b) => a[1].time - b[1].time);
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
const queues = { 2: [], 4: [] };       // 랜덤 매칭 대기열
const rooms = new Map();               // "인원:방이름" -> 대기자 배열
const send = (c, o) => { if (c && c.ws.readyState === 1) c.ws.send(JSON.stringify(o)); };
const liveIds = () => { const s = new Set(); for (const c of clients) if (c.id && !c.dead) s.add(c.id); return s; };

function topPayload() {
  const live = liveIds();
  return {
    t: 'top',
    list: stairsSorted().slice(0, 10).map(([id, s]) => ({ name: s.name, score: s.best, v: s.best, live: live.has(id) })),
    tlist: timeSorted().slice(0, 10).map(([, s]) => ({ name: s.name, ms: s.time, v: s.time })),
  };
}
setInterval(() => {                    // 랭킹 실시간 전송(변경 시)
  const now = Date.now();
  for (const c of clients) if (!c.dead && !c.match && now - c.lastT > 8000) { c.dead = true; topDirty = true; }
  if (!topDirty) return; topDirty = false;
  const m = JSON.stringify(topPayload());
  for (const c of clients) if (c.ws.readyState === 1) c.ws.send(m);
}, 400);

function bump(c, s) { const e = scores[c.id]; if (e && s > (e.best || 0)) { e.best = s; save(); } }

// ───────── 대기열 / 방 ─────────
function leaveWait(c) {
  for (const n of [2, 4]) {
    const q = queues[n], i = q.indexOf(c);
    if (i >= 0) { q.splice(i, 1); q.forEach(w => send(w, { t: 'wait', room: null, n, have: q.length })); }
  }
  if (c.waitKey) {
    const arr = rooms.get(c.waitKey);
    if (arr) {
      const i = arr.indexOf(c); if (i >= 0) arr.splice(i, 1);
      if (!arr.length) rooms.delete(c.waitKey);
      else arr.forEach(w => send(w, { t: 'wait', room: c.waitRoom, n: c.waitN, have: arr.length }));
    }
    c.waitKey = null;
  }
}
function joinWait(c, n, room) {
  leaveWait(c); forfeit(c); c.match = null;
  let arr;
  if (room) { const key = n + ':' + room; if (!rooms.has(key)) rooms.set(key, []); arr = rooms.get(key); c.waitKey = key; c.waitRoom = room; c.waitN = n; }
  else arr = queues[n];
  arr.push(c);
  arr.forEach(w => send(w, { t: 'wait', room: room || null, n, have: arr.length }));
  if (arr.length >= n) {
    const ps = arr.splice(0, n);
    if (room && !arr.length) rooms.delete(c.waitKey);
    ps.forEach(w => { w.waitKey = null; });
    startMatch(ps);
  }
}

// ───────── 대전 ─────────
function startMatch(ps) {
  const n = ps.length;
  const M = { n, p: ps, score: Array(n).fill(0), dead: Array(n).fill(false), order: [], over: false, dm: false, draw: false, rematch: Array(n).fill(false) };
  ps.forEach((c, i) => { c.match = M; c.side = i; });
  const seed = 1 + Math.floor(Math.random() * 2147483646);
  const players = ps.map(c => ({ name: c.name, gender: c.gender || 'm' }));
  ps.forEach((c, i) => send(c, { t: 'match', seed, n, me: i, players }));
}
function finish(M, placeOf, reason) {
  M.over = true;
  const results = M.p.map((c, k) => ({ name: c.name, score: M.score[k], place: placeOf[k] })).sort((a, b) => a.place - b.place);
  M.p.forEach((c, k) => send(c, { t: 'end', n: M.n, place: placeOf[k], result: placeOf[k] === 1 ? (M.draw ? 'draw' : 'win') : 'lose', results, reason }));
}
function matchScore(c, s, dead) {
  const M = c.match; if (!M || M.over) return;
  const i = c.side;
  if (M.dead[i]) return;                                   // 탈락한 사람의 기록은 더 바뀌지 않음
  M.score[i] = s; M.dead[i] = dead;
  M.p.forEach((q, j) => { if (j !== i) send(q, { t: 'opp', i, score: s, dead }); });
  if (dead) M.order.push(i);
  if (M.n === 2) {                                         // 1:1 규칙
    const j = 1 - i;
    if (M.dead[0] && M.dead[1]) { const w = M.score[0] > M.score[1] ? 0 : M.score[1] > M.score[0] ? 1 : -1; M.draw = w === -1; finish(M, w === -1 ? [1, 1] : (w === 0 ? [1, 2] : [2, 1]), 'both'); }
    else if (M.dead[j] && !M.dead[i] && s > M.score[j]) finish(M, i === 0 ? [1, 2] : [2, 1], 'passed');   // 살아있는 쪽이 먼저 탈락한 상대 기록을 넘김
    else if (M.dead[i] && !M.dead[j] && M.score[j] > s) finish(M, j === 0 ? [1, 2] : [2, 1], 'passed');   // 탈락했는데 상대가 이미 더 높음
  } else {                                                 // 4인전: 마지막 생존자 우승, 탈락 순서대로 등수 결정
    const alive = M.dead.map((d, k) => d ? -1 : k).filter(k => k >= 0);
    if (dead && alive.length === 2 && !M.dm) { M.dm = true; M.p.forEach(q => send(q, { t: 'dm' })); }   // 2명 남으면 데스매치
    if (alive.length <= 1) {
      const rank = [...alive, ...M.order.slice().reverse()];
      const placeOf = Array(M.n).fill(M.n); rank.forEach((k, idx) => { placeOf[k] = idx + 1; });
      finish(M, placeOf, 'last');
    }
  }
}
function forfeit(c) {
  const M = c.match; c.match = null;
  if (!M || M.over) return;
  const i = c.side;
  if (M.n === 2) { const pl = [2, 2]; pl[1 - i] = 1; finish(M, pl, 'left'); }
  else { c.match = M; matchScore(c, M.score[i], true); c.match = null; }
}

// ───────── 접속 처리 ─────────
wss.on('connection', ws => {
  const c = { ws, id: null, name: 'player', gender: 'm', score: 0, lastT: Date.now(), dead: true, match: null, side: 0, waitKey: null, waitRoom: null, waitN: 2 };
  clients.add(c);
  send(c, topPayload());
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    const now = Date.now();
    switch (m.t) {
      case 'hello': case 'name': {
        if (m.t === 'hello') c.id = clean(m.id, 40) || null;
        c.name = clean(m.name) || 'player';
        if (m.gender === 'f' || m.gender === 'a' || m.gender === 'm') c.gender = m.gender;
        if (c.id) { if (!scores[c.id]) scores[c.id] = { name: c.name, best: 0 }; else scores[c.id].name = c.name; save(); }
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
      case 'time': {                                       // 200타임 기록 제출 (4초 미만은 불가능한 기록으로 무시)
        if (!c.id || !scores[c.id]) return;
        const ms = Math.floor(+m.ms); if (!(ms >= 4000 && ms < 3600000)) return;
        const e = scores[c.id], nb = !e.time || ms < e.time;
        if (nb) { e.time = ms; save(); }
        const rank = timeSorted().findIndex(([id]) => id === c.id) + 1;
        send(c, { t: 'timeres', ms, best: e.time, rank, newBest: nb });
        break; }
      case 'rank': {                                       // 전체 랭킹 요청
        const mode = m.mode === 'time' ? 'time' : 'stairs';
        const arr = mode === 'time' ? timeSorted() : stairsSorted(), live = liveIds();
        const val = s => mode === 'time' ? s.time : s.best;
        const list = arr.slice(0, 1000).map(([id, s]) => ({ name: s.name, v: val(s), live: mode === 'stairs' && live.has(id) }));
        const idx = c.id ? arr.findIndex(([id]) => id === c.id) : -1;
        send(c, { t: 'rank', mode, list, me: idx >= 0 ? { rank: idx + 1, v: val(arr[idx][1]) } : null });
        break; }
      case 'pvp_random': { if (!c.id) return; const n = m.n === 4 ? 4 : 2; joinWait(c, n, null); break; }
      case 'pvp_room': {
        if (!c.id) return; const room = clean(m.room, 20); if (!room) return;
        joinWait(c, m.n === 4 ? 4 : 2, room); break; }
      case 'pvp_rematch': {
        const M = c.match; if (!M || !M.over) break;
        M.rematch[c.side] = true;
        const have = M.rematch.filter(Boolean).length;
        M.p.forEach((pl, k) => send(pl, { t: 'rematch_wait', mine: M.rematch[k], have, n: M.n }));
        if (have === M.n && M.p.every(pl => pl.ws.readyState === 1 && pl.match === M)) startMatch(M.p.slice());
        break; }
      case 'pvp_cancel': leaveWait(c); forfeit(c); c.match = null; break;
    }
  });
  ws.on('close', () => { clients.delete(c); leaveWait(c); forfeit(c); topDirty = true; });
});

server.listen(PORT, () => console.log('무한 계단 서버 실행 중 → http://localhost:' + PORT));
