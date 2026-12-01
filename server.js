// 함께 듣는 신청곡 대기열 서버 (외부 패키지 없이 Node 18+ 만으로 실행)
// 실행: node server.js   →  재생 화면: http://localhost:3000/host , 신청 화면: http://<PC주소>:3000/
const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');
const crypto = require('crypto');

let PORT = Number(process.env.PORT) || 3000;
const MAX_QUEUE = 200;

// 제목 검색용 YouTube Data API 키: 환경변수 또는 youtube-api-key.txt 파일
function loadApiKey() {
  if (process.env.YOUTUBE_API_KEY) return process.env.YOUTUBE_API_KEY.trim();
  try {
    return fs.readFileSync(path.join(__dirname, 'youtube-api-key.txt'), 'utf8').trim();
  } catch {
    return '';
  }
}
const API_KEY = loadApiKey();

// 입장 비밀번호: 환경변수 ROOM_PASSWORD 또는 room-password.txt 파일. 비어 있으면 누구나 입장.
function loadPassword(envName, fileName) {
  if (process.env[envName]) return process.env[envName].trim();
  try {
    return fs.readFileSync(path.join(__dirname, fileName), 'utf8').trim();
  } catch {
    return '';
  }
}
const PASSWORD = loadPassword('ROOM_PASSWORD', 'room-password.txt');
// 진행자 비밀번호: 환경변수 HOST_PASSWORD 또는 host-password.txt 파일.
// 설정하면 재생 화면, 건너뛰기, 남의 곡 삭제는 진행자만 가능. 비어 있으면 재생 화면을 연 누구나 진행자.
const HOST_PASSWORD = loadPassword('HOST_PASSWORD', 'host-password.txt');
// 브라우저 쿠키에는 비밀번호 대신 이 값을 저장 (비밀번호를 바꾸면 모두 다시 입력해야 함)
const tokenFor = (pw, label) => (pw ? crypto.createHmac('sha256', pw).update(label).digest('hex') : '');
const AUTH_TOKEN = tokenFor(PASSWORD, 'jukebox-auth');
const HOST_TOKEN = tokenFor(HOST_PASSWORD, 'jukebox-host');

const safeEqual = (a, b) => {
  const x = crypto.createHash('sha256').update(String(a)).digest();
  const y = crypto.createHash('sha256').update(String(b)).digest();
  return crypto.timingSafeEqual(x, y);
};

function cookie(req, name) {
  const m = new RegExp(`(?:^|;\\s*)${name}=([0-9a-f]+)`).exec(req.headers.cookie || '');
  return m ? m[1] : '';
}

// 진행자 비밀번호로 들어온 사람인가 (진행자 비밀번호가 없으면 항상 false)
const hasHostCookie = (req) => !!HOST_PASSWORD && safeEqual(cookie(req, 'host'), HOST_TOKEN);

// 진행자 권한이 있는가 (진행자 비밀번호가 없으면 누구나 진행자)
const isHost = (req) => !HOST_PASSWORD || hasHostCookie(req);

// 입장할 수 있는가 (진행자 비밀번호로 들어온 사람은 입장 비밀번호 없이도 가능)
function isAuthed(req) {
  if (!PASSWORD) return true;
  return safeEqual(cookie(req, 'auth'), AUTH_TOKEN) || hasHostCookie(req);
}

// 비밀번호 대입 시도 방지: 같은 주소에서 10분에 10번까지만 틀릴 수 있음
const failures = new Map();
function clientIp(req) {
  return String(req.headers['x-forwarded-for'] || '').split(',')[0].trim() || req.socket.remoteAddress || '';
}
function tooManyFailures(ip) {
  const f = failures.get(ip);
  return !!f && f.until > Date.now() && f.count >= 10;
}
function recordFailure(ip) {
  const now = Date.now();
  const f = failures.get(ip);
  if (!f || f.until <= now) failures.set(ip, { count: 1, until: now + 10 * 60_000 });
  else f.count++;
  if (failures.size > 5000) failures.clear();
}

// ---- 상태 (메모리에만 보관: 서버를 끄면 초기화. 재생 화면이 사본을 갖고 있다가 /api/restore 로 되살림) ----
const BOOT_ID = crypto.randomUUID(); // 서버가 새로 켜질 때마다 바뀜 → 재생 화면이 재시작을 알아챔
let restored = false;                // 복구는 서버가 켜진 뒤 한 번만
let current = null; // { id, videoId, title, by }
let queue = [];     // 같은 형태. owner 는 신청자 clientId 의 해시 (원래 값은 알 수 없어 공개해도 됨)
let repeat = 'off';  // 'off' | 'all'(끝난 곡을 대기열 맨 뒤로) | 'one'(지금 곡 계속 반복)
const clients = new Set();

// 제목 검색 횟수: 유튜브는 남은 할당량을 알려주지 않으므로 이 서버가 직접 셈.
// 할당량은 미국 태평양 시간 자정(한국 시간 오후 4~5시)에 다시 채워짐.
const SEARCH_LIMIT = 100; // 하루 10,000 단위 ÷ 검색 한 번 100 단위
const quotaDay = () => new Intl.DateTimeFormat('en-CA', { timeZone: 'America/Los_Angeles' }).format(new Date());
let searchDay = quotaDay();
let searchUsed = 0;
function searchLeft() {
  if (quotaDay() !== searchDay) { searchDay = quotaDay(); searchUsed = 0; }
  return Math.max(0, SEARCH_LIMIT - searchUsed);
}

const ownerKey = (clientId) => crypto.createHash('sha256').update(String(clientId || '').slice(0, 64)).digest('hex');
const publicItem = (it) => it && { id: it.id, videoId: it.videoId, title: it.title, by: it.by, owner: it.owner };
const snapshot = () =>
  JSON.stringify({
    bootId: BOOT_ID, current: publicItem(current), queue: queue.map(publicItem), repeat, searchEnabled: !!API_KEY,
    searchLeft: API_KEY ? searchLeft() : null, searchLimit: SEARCH_LIMIT, searchDay,
  });

function broadcast() {
  const msg = `data: ${snapshot()}\n\n`;
  for (const res of clients) res.write(msg);
}

// ---- 유튜브 관련 ----
const ID_RE = /^[\w-]{11}$/;

function parseVideoId(input) {
  const s = String(input || '').trim();
  if (!/youtu\.?be/i.test(s)) return null;
  let url;
  try {
    url = new URL(/^https?:\/\//i.test(s) ? s : 'https://' + s);
  } catch {
    return null;
  }
  const host = url.hostname.replace(/^(www\.|m\.|music\.)/, '');
  let id = null;
  if (host === 'youtu.be') id = url.pathname.split('/')[1];
  else if (host === 'youtube.com' || host === 'youtube-nocookie.com') {
    if (url.pathname === '/watch') id = url.searchParams.get('v');
    else {
      const m = url.pathname.match(/^\/(shorts|embed|live|v)\/([\w-]{11})/);
      if (m) id = m[2];
    }
  }
  return id && ID_RE.test(id) ? id : null;
}

// 영상 제목 확인 (키 필요 없음). 없는 영상/외부 재생 금지 영상이면 오류.
async function fetchTitle(videoId) {
  const u = 'https://www.youtube.com/oembed?format=json&url=' +
    encodeURIComponent('https://www.youtube.com/watch?v=' + videoId);
  let r;
  try {
    r = await fetch(u, { signal: AbortSignal.timeout(8000) });
  } catch {
    return '제목을 불러오지 못한 영상';
  }
  if (r.status === 401 || r.status === 403) throw new UserError('이 영상은 외부 사이트 재생이 막혀 있어 추가할 수 없습니다.');
  if (!r.ok) throw new UserError('영상을 찾을 수 없습니다. 링크를 확인해 주세요.');
  const j = await r.json().catch(() => ({}));
  return String(j.title || '제목 없음').slice(0, 200);
}

const decodeEntities = (s) =>
  String(s)
    .replace(/&#(\d+);/g, (_, n) => String.fromCodePoint(Number(n)))
    .replace(/&quot;/g, '"').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&');

async function searchVideos(q) {
  if (!API_KEY) throw new UserError('제목 검색이 아직 설정되지 않았습니다. 유튜브 링크를 붙여넣어 주세요.');
  const u = new URL('https://www.googleapis.com/youtube/v3/search');
  u.search = new URLSearchParams({
    part: 'snippet', type: 'video', videoEmbeddable: 'true', maxResults: '5', q, key: API_KEY,
  });
  const r = await fetch(u, { signal: AbortSignal.timeout(8000) });
  searchLeft(); // 날짜가 바뀌었으면 먼저 초기화
  if (r.status === 403) searchUsed = SEARCH_LIMIT; // 할당량 소진 (이 서버가 세지 못한 사용분이 있었던 경우 포함)
  else if (r.ok) searchUsed++;
  broadcast();
  if (r.status === 403) throw new UserError('오늘 검색 가능 횟수를 모두 썼거나 API 키에 문제가 있습니다. 링크로 추가해 주세요.');
  if (!r.ok) throw new UserError('검색에 실패했습니다. 잠시 후 다시 시도해 주세요.');
  const j = await r.json();
  return (j.items || [])
    .filter((it) => it.id && ID_RE.test(it.id.videoId || ''))
    .map((it) => ({
      videoId: it.id.videoId,
      title: decodeEntities(it.snippet.title),
      channel: decodeEntities(it.snippet.channelTitle || ''),
      thumb: it.snippet.thumbnails?.default?.url || '',
    }));
}

// ---- HTTP 도우미 ----
class UserError extends Error {}

function sendJson(res, status, obj) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj));
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let data = '';
    req.on('data', (c) => {
      data += c;
      if (data.length > 300_000) {
        reject(new UserError('요청이 너무 큽니다.'));
        req.destroy();
      }
    });
    req.on('end', () => {
      try {
        resolve(data ? JSON.parse(data) : {});
      } catch {
        reject(new UserError('잘못된 요청입니다.'));
      }
    });
    req.on('error', reject);
  });
}

function lanAddresses() {
  const out = [];
  for (const [name, list] of Object.entries(os.networkInterfaces())) {
    // 가상 머신/WSL 용 가상 어댑터는 다른 기기에서 접속할 수 없으므로 제외
    if (/vEthernet|WSL|Hyper-V|VirtualBox|VMware|Loopback/i.test(name)) continue;
    for (const a of list || []) if (a.family === 'IPv4' && !a.internal) out.push(`http://${a.address}:${PORT}/`);
  }
  return out;
}

// 다음 곡으로. 전체 반복이면 방금 곡을 대기열 맨 뒤에 다시 넣음 (drop: 재생 불가 영상은 버림)
function advance(drop) {
  // 새 id 를 줘야 대기열에 한 곡뿐일 때도 재생 화면이 "새 곡"으로 알고 다시 재생함
  if (current && repeat === 'all' && !drop) queue.push({ ...current, id: crypto.randomUUID() });
  current = queue.shift() || null;
}

// ---- API ----
const api = {
  async 'POST /api/search'(body) {
    const q = String(body.q || '').trim().slice(0, 100);
    if (!q) throw new UserError('검색어를 입력해 주세요.');
    return { results: await searchVideos(q) };
  },

  // input(링크) 또는 videoId(검색 결과에서 고른 것)로 추가
  async 'POST /api/add'(body) {
    const videoId = ID_RE.test(body.videoId || '') ? body.videoId : parseVideoId(body.input);
    if (!videoId) throw new UserError('유튜브 링크가 아닙니다.');
    if (queue.length >= MAX_QUEUE) throw new UserError('대기열이 가득 찼습니다.');
    const title = await fetchTitle(videoId);
    const item = {
      id: crypto.randomUUID(),
      videoId,
      title,
      by: String(body.name || '').trim().slice(0, 20) || '익명',
      owner: ownerKey(body.clientId),
    };
    if (current) queue.push(item);
    else current = item;
    broadcast();
    return { added: publicItem(item) };
  },

  // 본인이 신청한 곡이거나 재생 화면에서 요청한 경우에만 삭제
  async 'POST /api/remove'(body, req) {
    const i = queue.findIndex((it) => it.id === body.id);
    if (i === -1) return { ok: true };
    const asHost = !!body.host && isHost(req);
    if (!asHost && queue[i].owner !== ownerKey(body.clientId)) throw new UserError('본인이 신청한 곡만 지울 수 있습니다.');
    queue.splice(i, 1);
    broadcast();
    return { ok: true };
  },

  // 재생 화면이 "지금 곡(id)이 끝났다/건너뛴다"고 알림. id 가 다르면 이미 넘어간 것이므로 무시.
  // 대기열 순서 변경 (진행자 전용): id 의 곡을 to 번째(0부터) 자리로 옮김
  async 'POST /api/move'(body, req) {
    if (!body.host || !isHost(req)) throw new UserError('진행자만 순서를 바꿀 수 있습니다.');
    const from = queue.findIndex((it) => it.id === body.id);
    if (from === -1) return { ok: true };
    const to = Math.max(0, Math.min(queue.length - 1, Math.trunc(Number(body.to)) || 0));
    if (to !== from) {
      const [item] = queue.splice(from, 1);
      queue.splice(to, 0, item);
      broadcast();
    }
    return { ok: true };
  },

  // 대기열 섞기 (진행자 전용)
  async 'POST /api/shuffle'(body, req) {
    if (!body.host || !isHost(req)) throw new UserError('진행자만 대기열을 섞을 수 있습니다.');
    for (let i = queue.length - 1; i > 0; i--) {
      const j = crypto.randomInt(i + 1);
      [queue[i], queue[j]] = [queue[j], queue[i]];
    }
    broadcast();
    return { ok: true };
  },

  // 반복 방식 바꾸기 (진행자 전용)
  async 'POST /api/repeat'(body, req) {
    if (!body.host || !isHost(req)) throw new UserError('진행자만 반복 설정을 바꿀 수 있습니다.');
    if (!['off', 'all', 'one'].includes(body.mode)) throw new UserError('잘못된 요청입니다.');
    repeat = body.mode;
    broadcast();
    return { ok: true };
  },

  async 'POST /api/next'(body, req) {
    if (!isHost(req)) throw new UserError('진행자만 곡을 넘길 수 있습니다.');
    if (current && body.id === current.id) {
      advance(!!body.drop);
      broadcast();
    }
    return { ok: true };
  },

  // 재생 화면이 몇 분마다 부름: 무료 서버가 "요청 없음"으로 잠들지 않게 함
  async 'GET /api/ping'() {
    return { ok: true };
  },

  // 서버가 새로 켜져 대기열이 사라졌을 때, 재생 화면이 갖고 있던 사본으로 되살림 (진행자 전용, 켜진 뒤 한 번만)
  async 'POST /api/restore'(body, req) {
    if (!body.host || !isHost(req)) throw new UserError('진행자만 복구할 수 있습니다.');
    if (restored) return { ok: true, restored: false };
    restored = true;
    const clean = (it) =>
      it && ID_RE.test(it.videoId || '') && {
        id: /^[0-9a-f-]{36}$/.test(it.id || '') ? it.id : crypto.randomUUID(),
        videoId: it.videoId,
        title: String(it.title || '제목 없음').slice(0, 200),
        by: String(it.by || '').trim().slice(0, 20) || '익명',
        owner: /^[0-9a-f]{64}$/.test(it.owner || '') ? it.owner : '',
      };
    const saved = [body.current, ...(Array.isArray(body.queue) ? body.queue : [])].map(clean).filter(Boolean);
    // 복구 전에 누가 새로 신청한 곡이 있으면 되살린 곡들 뒤에 붙임
    const seen = new Set();
    const all = [...saved, ...(current ? [current] : []), ...queue]
      .filter((it) => !seen.has(it.id) && seen.add(it.id))
      .slice(0, MAX_QUEUE + 1);
    current = all.shift() || null;
    queue = all;
    if (['off', 'all', 'one'].includes(body.repeat)) repeat = body.repeat;
    // 오늘 쓴 검색 횟수도 되살림
    const left = Number(body.searchLeft);
    if (body.searchDay === quotaDay() && Number.isInteger(left) && left >= 0 && left <= SEARCH_LIMIT) {
      searchLeft();
      searchUsed = Math.max(searchUsed, SEARCH_LIMIT - left);
    }
    broadcast();
    return { ok: true, restored: true };
  },

  async 'GET /api/info'(body, req) {
    const ok = isAuthed(req);
    return {
      locked: !ok,
      hostRequired: !!HOST_PASSWORD,
      hostLocked: !isHost(req),
      addresses: ok ? lanAddresses() : [],
      searchEnabled: !!API_KEY,
    };
  },

  // role 이 'host' 면 진행자 비밀번호, 아니면 입장 비밀번호를 확인
  async 'POST /api/login'(body, req, res) {
    const ip = clientIp(req);
    if (tooManyFailures(ip)) throw new UserError('여러 번 틀렸습니다. 10분 뒤에 다시 시도해 주세요.');
    const asHost = body.role === 'host';
    const expected = asHost ? HOST_PASSWORD : PASSWORD;
    if (expected && !safeEqual(String(body.password || ''), expected)) {
      recordFailure(ip);
      throw new UserError('비밀번호가 맞지 않습니다.');
    }
    if (expected) {
      const secure = req.headers['x-forwarded-proto'] === 'https' ? '; Secure' : '';
      const name = asHost ? 'host' : 'auth';
      const token = asHost ? HOST_TOKEN : AUTH_TOKEN;
      res.setHeader('Set-Cookie', `${name}=${token}; Path=/; HttpOnly; SameSite=Lax; Max-Age=2592000${secure}`);
    }
    return { ok: true };
  },
};

// 비밀번호 없이도 쓸 수 있는 주소
const PUBLIC_API = new Set(['GET /api/info', 'POST /api/login']);

const page = path.join(__dirname, 'public', 'index.html');

const server = http.createServer(async (req, res) => {
  const { pathname } = new URL(req.url, 'http://x');

  if (req.method === 'GET' && (pathname === '/' || pathname === '/host')) {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    return fs.createReadStream(page).pipe(res);
  }

  if (pathname.startsWith('/api/') && !PUBLIC_API.has(`${req.method} ${pathname}`) && !isAuthed(req))
    return sendJson(res, 401, { error: '비밀번호를 입력해 주세요.' });

  if (req.method === 'GET' && pathname === '/api/events') {
    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-store',
      Connection: 'keep-alive',
    });
    res.write(`data: ${snapshot()}\n\n`);
    clients.add(res);
    req.on('close', () => clients.delete(res));
    return;
  }

  const handler = api[`${req.method} ${pathname}`];
  if (!handler) return sendJson(res, 404, { error: '없는 주소입니다.' });
  try {
    const body = req.method === 'POST' ? await readBody(req) : {};
    sendJson(res, 200, await handler(body, req, res));
  } catch (e) {
    if (e instanceof UserError) return sendJson(res, 400, { error: e.message });
    console.error(e);
    sendJson(res, 500, { error: '서버 오류가 발생했습니다.' });
  }
});

// 연결 유지용 신호 (프록시/브라우저가 끊지 않도록)
setInterval(() => {
  for (const res of clients) res.write(': ping\n\n');
}, 25_000);

// 포트가 이미 쓰이고 있으면 다음 번호로 시도
let tries = 0;
server.on('error', (e) => {
  if (e.code === 'EADDRINUSE' && tries++ < 20) server.listen(++PORT, '0.0.0.0');
  else throw e;
});

server.listen(PORT, '0.0.0.0');
server.on('listening', () => {
  console.log('신청곡 서버가 켜졌습니다.\n');
  console.log(`  재생 화면 (스피커 연결된 이 PC에서 열기):  http://localhost:${PORT}/host`);
  for (const a of lanAddresses()) console.log(`  신청 화면 (같은 와이파이의 다른 기기):      ${a}`);
  console.log(`\n  제목 검색: ${API_KEY ? '사용 가능' : '꺼짐 (youtube-api-key.txt 에 API 키를 넣으면 켜집니다)'}`);
  console.log(`  입장 비밀번호: ${PASSWORD ? '켜짐' : '꺼짐 (room-password.txt 에 비밀번호를 넣으면 켜집니다)'}`);
  console.log(`  진행자 비밀번호: ${HOST_PASSWORD ? '켜짐' : '꺼짐 (host-password.txt 에 비밀번호를 넣으면 켜집니다)'}`);
  console.log('  끄려면 Ctrl+C');
});
