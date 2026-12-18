// WORLD NATIONS V4 - 온라인 멀티플레이 서버 (외부 패키지 없음, Node 16+)
//
// 역할: index.html 을 제공하고, 같은 방 코드에 접속한 플레이어들 사이로 메시지를 중계합니다.
//   - 게임 규칙/상태는 각 브라우저(방장 포함)가 처리하고, 서버는 "방 코드별 중계 + 접속 관리"만 합니다.
//   - 통신 방식은 기존 게임이 쓰던 그대로입니다:  GET /api/events (SSE) + POST /api/send
//
// 실행:  npm start      (또는 node server.js)
// 포트:  process.env.PORT (Render 등) / 없으면 3000
const http = require('http'), fs = require('fs'), path = require('path');

const PORT = Number(process.env.PORT) || 3000;
const HOST = '0.0.0.0';                                   // 외부(다른 기기) 접속 허용
const ROOT = __dirname;
const GRACE_MS = Number(process.env.WN_GRACE_MS) || 20000; // 연결이 끊긴 플레이어를 퇴장 처리하기 전 대기 시간
const MAX_CLIENTS_PER_ROOM = 200;
const MAX_BODY = 1e6;                                      // 메시지 1개 최대 크기(바이트)
const RATE_WINDOW = 10000, RATE_MAX = 600;                 // 접속자당 10초에 600개까지

const CODE_RE = /^[A-Z0-9]{4,10}$/, ID_RE = /^[A-Za-z0-9_-]{3,40}$/;
const started = Date.now();
const rooms = new Map();   // code -> { clients: Map(id -> res), gone: Map(id -> timer) }
const rate = new Map();    // id -> { t, n }

const log = (...a) => console.log(new Date().toISOString(), ...a);
const safeWrite = (res, s) => { try { res.write(s); return true; } catch { return false; } };

function cors(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');       // index.html 을 다른 주소에 올려도 이 서버를 쓸 수 있게
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  res.setHeader('Access-Control-Max-Age', '86400');
}
function json(res, status, obj) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj));
}
const roomOf = code => rooms.get(code);
function broadcast(code, data, exceptId) {
  const r = roomOf(code); if (!r) return;
  const line = 'data: ' + data.replace(/\r?\n/g, '') + '\n\n';
  for (const [pid, c] of r.clients) if (pid !== exceptId && !safeWrite(c, line)) r.clients.delete(pid);
}
function readBody(req) {
  return new Promise((resolve, reject) => {
    let b = '', size = 0;
    req.on('data', c => { size += c.length; if (size > MAX_BODY) { reject(new Error('too large')); req.destroy(); return; } b += c; });
    req.on('end', () => resolve(b));
    req.on('error', reject);
  });
}
function allowed(id) {
  const now = Date.now(), r = rate.get(id);
  if (!r || now - r.t > RATE_WINDOW) { rate.set(id, { t: now, n: 1 }); return true; }
  return ++r.n <= RATE_MAX;
}

function dropClient(code, id, res) {
  const r = roomOf(code); if (!r) return;
  if (r.clients.get(id) !== res) return;                   // 이미 새 연결로 교체된 경우
  r.clients.delete(id);
  // 잠깐 끊겼다 다시 붙는 경우를 위해 유예 시간 후에만 "퇴장" 알림
  const timer = setTimeout(() => {
    r.gone.delete(id); rate.delete(id);
    if (!r.clients.has(id)) {
      broadcast(code, JSON.stringify({ t: 'peer_gone', pid: id }));
      log('퇴장', code, id);
    }
    if (!r.clients.size && !r.gone.size) { rooms.delete(code); log('방 삭제', code); }
  }, GRACE_MS);
  r.gone.set(id, timer);
}

const server = http.createServer(async (req, res) => {
  try {
    cors(res);
    const u = new URL(req.url, 'http://x');
    if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }

    // ----- 상태 확인
    if (u.pathname === '/api/ping') { res.writeHead(200, { 'Content-Type': 'text/plain', 'Cache-Control': 'no-store' }); return res.end('wn-ok'); }
    if (u.pathname === '/health' || u.pathname === '/api/health') {
      let clients = 0; for (const r of rooms.values()) clients += r.clients.size;
      return json(res, 200, { status: 'ok', rooms: rooms.size, clients, uptime: Math.round((Date.now() - started) / 1000) });
    }

    // ----- 방 코드 확인 (참가 전에 빠르게 "없는 방" 판단)
    if (u.pathname === '/api/room') {
      const code = (u.searchParams.get('code') || '').toUpperCase();
      if (!CODE_RE.test(code)) return json(res, 400, { error: 'bad code' });
      const n = roomOf(code) ? roomOf(code).clients.size : 0;
      return json(res, 200, { code, exists: n > 0, clients: n });
    }

    // ----- 실시간 수신 (SSE)
    if (u.pathname === '/api/events' && req.method === 'GET') {
      const code = (u.searchParams.get('code') || '').toUpperCase(), id = u.searchParams.get('id') || '';
      if (!CODE_RE.test(code) || !ID_RE.test(id)) { res.writeHead(400); return res.end('bad request'); }
      let r = roomOf(code);
      if (!r) { r = { clients: new Map(), gone: new Map() }; rooms.set(code, r); log('방 생성', code); }
      if (r.clients.size >= MAX_CLIENTS_PER_ROOM && !r.clients.has(id)) { res.writeHead(503); return res.end('room full'); }
      res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8', 'Cache-Control': 'no-store, no-transform', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
      res.write('retry: 2000\n: connected\n\n');
      const old = r.clients.get(id);
      if (old) { try { old.end(); } catch {} }               // 같은 플레이어의 재접속: 이전 연결 교체
      const t = r.gone.get(id); if (t) { clearTimeout(t); r.gone.delete(id); }
      r.clients.set(id, res);
      req.on('close', () => dropClient(code, id, res));
      res.on('error', () => dropClient(code, id, res));
      return;
    }

    // ----- 메시지 중계
    if (u.pathname === '/api/send' && req.method === 'POST') {
      const code = (u.searchParams.get('code') || '').toUpperCase(), id = u.searchParams.get('id') || '';
      if (!CODE_RE.test(code) || !ID_RE.test(id)) { res.writeHead(400); return res.end('bad request'); }
      if (!allowed(id)) { res.writeHead(429); return res.end('too many requests'); }
      let data;
      try { data = await readBody(req); JSON.parse(data); } catch { res.writeHead(400); return res.end('bad json'); }
      broadcast(code, data, id);
      res.writeHead(204); return res.end();
    }

    // ----- 게임 파일 (index.html 만 제공)
    if (req.method === 'GET' && (u.pathname === '/' || u.pathname === '/index.html')) {
      return fs.readFile(path.join(ROOT, 'index.html'), (e, d) => {
        if (e) { res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' }); return res.end('index.html 을 찾을 수 없습니다.'); }
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' }); res.end(d);
      });
    }
    if (u.pathname === '/favicon.ico') { res.writeHead(204); return res.end(); }
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); res.end('Not found');
  } catch (e) {
    log('요청 처리 오류', e && e.message);
    try { if (!res.headersSent) res.writeHead(500); res.end(); } catch {}
  }
});

// Render 등 프록시 뒤에서 끊김 없이 동작하도록
server.keepAliveTimeout = 65000;
server.headersTimeout = 66000;

// 20초마다 모든 연결에 하트비트 (프록시가 유휴 연결을 끊지 않게)
const hb = setInterval(() => {
  for (const [code, r] of rooms) for (const [id, c] of r.clients) if (!safeWrite(c, ': hb\n\n')) dropClient(code, id, c);
}, 20000);
hb.unref();

server.on('error', e => {
  if (e.code === 'EADDRINUSE') console.error(`\n포트 ${PORT} 이(가) 이미 사용 중입니다. 다른 포트로 실행하세요.  예) PORT=3001 npm start\n`);
  else console.error('서버 오류:', e.message);
  process.exit(1);
});
server.listen(PORT, HOST, () => log(`WORLD NATIONS 서버 실행 중 → http://localhost:${PORT}  (상태 확인: /health)`));

// 예기치 못한 오류로 서버 전체가 죽지 않게
process.on('uncaughtException', e => log('uncaughtException', e && e.stack || e));
process.on('unhandledRejection', e => log('unhandledRejection', e && e.stack || e));

// 종료(Render 재배포/재시작 포함) 시: 접속자에게 알리고 정리
function shutdown(sig) {
  log(sig, '수신 - 서버를 종료합니다.');
  for (const r of rooms.values()) for (const c of r.clients.values()) { safeWrite(c, 'data: {"t":"server_closing"}\n\n'); try { c.end(); } catch {} }
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 3000).unref();
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
