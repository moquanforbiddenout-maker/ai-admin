'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = Number(process.env.PORT || 3000);
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || 'admin123';
const API_KEY = process.env.DEEPSEEK_API_KEY || '';
const BASE_URL = (process.env.DEEPSEEK_BASE_URL || 'https://api.deepseek.com/v1').replace(/\/+$/, '');
const MODEL = process.env.MODEL || 'deepseek-chat';

const ROOT = __dirname;
const PUBLIC_DIR = path.join(ROOT, 'public');
const DATA_DIR = path.join(ROOT, 'data');
const DB_FILE = path.join(DATA_DIR, 'db.json');

fs.mkdirSync(DATA_DIR, { recursive: true });

function defaultDb() {
  return { users: [], messages: [], settings: { aiAvatar: '' }, nextUserId: 1, nextMsgId: 1 };
}
let db = defaultDb();
if (fs.existsSync(DB_FILE)) {
  try {
    const s = JSON.parse(fs.readFileSync(DB_FILE, 'utf8'));
    db = Object.assign(defaultDb(), s);
    if (!db.settings) db.settings = { aiAvatar: '' };
  } catch (e) { console.error('读取 db.json 失败'); }
}
let saveTimer = null;
function saveDb() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    try { fs.writeFileSync(DB_FILE, JSON.stringify(db)); }
    catch (e) { console.error('保存失败：', e.message); }
  }, 80);
}

const adminTokens = new Set();

function json(res, code, obj) {
  const body = Buffer.from(JSON.stringify(obj), 'utf8');
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': body.length });
  res.end(body);
}
function readBody(req, limit) {
  limit = limit || 30 * 1024 * 1024;
  return new Promise((resolve, reject) => {
    let size = 0; const chunks = [];
    req.on('data', c => {
      size += c.length;
      if (size > limit) { reject(new Error('请求体过大')); req.destroy(); return; }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}
async function readJson(req) {
  const raw = await readBody(req);
  return raw ? JSON.parse(raw) : {};
}
function serveStatic(res, rel, type) {
  fs.readFile(path.join(PUBLIC_DIR, rel), (err, data) => {
    if (err) { res.writeHead(404); res.end('Not Found'); return; }
    res.writeHead(200, { 'Content-Type': type });
    res.end(data);
  });
}
function isAdmin(req) {
  const t = (req.headers['authorization'] || '').replace(/^Bearer\s+/i, '').trim();
  return !!t && adminTokens.has(t);
}
function getUser(req) {
  const id = Number(req.headers['x-user-id']);
  return id ? db.users.find(u => u.id === id) : null;
}
function publicUser(u) {
  return { id: u.id, name: u.name, avatar: u.avatar || '', persona: u.persona || '',
    banned: !!u.banned, banReason: u.banReason || '', createdAt: u.createdAt };
}
function publicMsg(m) {
  return { id: m.id, role: m.role, text: m.text || '', images: m.images || [],
    reasoning: m.reasoning || '', createdAt: m.createdAt };
}

async function handleChat(req, res) {
  const user = getUser(req);
  if (!user) return json(res, 401, { error: '用户不存在，请重新注册' });
  if (user.banned) return json(res, 403, { error: 'banned', reason: user.banReason || '管理员已禁止你使用 AI' });

  let body;
  try { body = await readJson(req); } catch (e) { return json(res, 400, { error: '请求格式错误' }); }

  const text = String(body.text || '').slice(0, 20000);
  const images = Array.isArray(body.images) ? body.images.filter(s => typeof s === 'string').slice(0, 6) : [];
  if (!text && !images.length) return json(res, 400, { error: '消息为空' });

  db.messages.push({ id: db.nextMsgId++, userId: user.id, role: 'user', text, images, createdAt: Date.now() });
  saveDb();

  if (!API_KEY) return json(res, 500, { error: '服务器未配置 DEEPSEEK_API_KEY' });

  const recent = db.messages.filter(m => m.userId === user.id).slice(-30);
  const messages = [];
  if (user.persona) messages.push({ role: 'system', content: user.persona });
  for (const m of recent) {
    if (m.role === 'user') {
      if (m.images && m.images.length) {
        const parts = [];
        if (m.text) parts.push({ type: 'text', text: m.text });
        m.images.forEach(u => parts.push({ type: 'image_url', image_url: { url: u } }));
        messages.push({ role: 'user', content: parts });
      } else {
        messages.push({ role: 'user', content: m.text || '' });
      }
    } else {
      messages.push({ role: 'assistant', content: m.text || '' });
    }
  }

  let upstream;
  try {
    upstream = await fetch(BASE_URL + '/chat/completions', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Authorization': 'Bearer ' + API_KEY },
      body: JSON.stringify({ model: MODEL, messages, stream: true })
    });
  } catch (e) {
    return json(res, 502, { error: '上游请求失败：' + e.message });
  }
  if (!upstream.ok) {
    const t = await upstream.text().catch(() => '');
    return json(res, upstream.status, { error: '上游错误：' + t.slice(0, 300) });
  }

  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache',
    'Connection': 'keep-alive',
    'X-Accel-Buffering': 'no'
  });

  const reader = upstream.body.getReader();
  const decoder = new TextDecoder();
  let buf = '', content = '', reasoning = '';

  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      const chunk = decoder.decode(value, { stream: true });
      res.write(chunk);
      buf += chunk;
      const lines = buf.split('\n');
      buf = lines.pop();
      for (const line of lines) {
        const t = line.trim();
        if (!t.startsWith('data:')) continue;
        const data = t.slice(5).trim();
        if (data === '[DONE]') continue;
        try {
          const j = JSON.parse(data);
          const d = j.choices && j.choices[0] && j.choices[0].delta;
          if (!d) continue;
          if (d.content) content += d.content;
          if (d.reasoning_content) reasoning += d.reasoning_content;
        } catch (e) {}
      }
    }
  } catch (e) {
  } finally {
    try { res.end(); } catch (e) {}
  }

  if (content || reasoning) {
    db.messages.push({
      id: db.nextMsgId++, userId: user.id, role: 'assistant',
      text: content, reasoning, createdAt: Date.now()
    });
    saveDb();
  }
}

const server = http.createServer(async (req, res) => {
  let url;
  try { url = new URL(req.url, 'http://localhost'); }
  catch (e) { res.writeHead(400); res.end(); return; }
  const p = url.pathname;

  try {
    if (req.method === 'GET' && (p === '/' || p === '/index.html'))
      return serveStatic(res, 'index.html', 'text/html; charset=utf-8');
    if (req.method === 'GET' && (p === '/admin' || p === '/admin.html'))
      return serveStatic(res, 'admin.html', 'text/html; charset=utf-8');

    if (req.method === 'POST' && p === '/api/admin/login') {
      const body = await readJson(req);
      if (String(body.password || '') !== ADMIN_PASSWORD)
        return json(res, 403, { error: '密码错误' });
      const token = crypto.randomBytes(24).toString('hex');
      adminTokens.add(token);
      return json(res, 200, { token });
    }

    if (req.method === 'GET' && p === '/api/admin/overview') {
      if (!isAdmin(req)) return json(res, 401, { error: '未登录' });
      const users = db.users.map(u => {
        const msgs = db.messages.filter(m => m.userId === u.id);
        const last = msgs.length ? msgs[msgs.length - 1].createdAt : u.createdAt;
        return Object.assign(publicUser(u), { messageCount: msgs.length, lastActive: last });
      }).sort((a, b) => b.lastActive - a.lastActive);
      return json(res, 200, {
        users,
        aiAvatar: db.settings.aiAvatar || '',
        stats: {
          totalUsers: db.users.length,
          totalMessages: db.messages.length,
          bannedUsers: db.users.filter(u => u.banned).length
        }
      });
    }

    if (req.method === 'GET' && p === '/api/admin/messages') {
      if (!isAdmin(req)) return json(res, 401, { error: '未登录' });
      const uid = Number(url.searchParams.get('userId'));
      const u = db.users.find(x => x.id === uid);
      if (!u) return json(res, 404, { error: '用户不存在' });
      return json(res, 200, {
        user: publicUser(u),
        aiAvatar: db.settings.aiAvatar || '',
        messages: db.messages.filter(m => m.userId === uid).map(publicMsg)
      });
    }

    if (req.method === 'POST' && p === '/api/admin/ban') {
      if (!isAdmin(req)) return json(res, 401, { error: '未登录' });
      const body = await readJson(req);
      const u = db.users.find(x => x.id === Number(body.userId));
      if (!u) return json(res, 404, { error: '用户不存在' });
      u.banned = !!body.banned;
      u.banReason = String(body.reason || '').slice(0, 300);
      saveDb();
      return json(res, 200, { ok: true });
    }

    if (req.method === 'POST' && p === '/api/register') {
      const body = await readJson(req);
      const name = String(body.name || '').trim().slice(0, 30) || ('用户' + db.nextUserId);
      const u = {
        id: db.nextUserId++, name,
        avatar: String(body.avatar || '').slice(0, 500000),
        persona: String(body.persona || '').slice(0, 4000),
        banned: false, banReason: '', createdAt: Date.now()
      };
      db.users.push(u);
      saveDb();
      return json(res, 200, { user: publicUser(u) });
    }

    if (req.method === 'GET' && p === '/api/me') {
      const u = getUser(req);
      if (!u) return json(res, 401, { error: '用户不存在' });
      return json(res, 200, {
        user: publicUser(u),
        aiAvatar: db.settings.aiAvatar || '',
        messages: db.messages.filter(m => m.userId === u.id).map(publicMsg)
      });
    }

    if (req.method === 'POST' && p === '/api/me/avatar') {
      const u = getUser(req);
      if (!u) return json(res, 401, { error: '用户不存在' });
      const body = await readJson(req);
      u.avatar = String(body.dataUrl || '').slice(0, 500000);
      saveDb();
      return json(res, 200, { ok: true });
    }

    if (req.method === 'POST' && p === '/api/me/persona') {
      const u = getUser(req);
      if (!u) return json(res, 401, { error: '用户不存在' });
      const body = await readJson(req);
      u.persona = String(body.persona || '').slice(0, 4000);
      saveDb();
      return json(res, 200, { ok: true });
    }

    if (req.method === 'POST' && p === '/api/chat') return await handleChat(req, res);

    res.writeHead(404); res.end('Not Found');
  } catch (e) {
    console.error(e);
    if (!res.headersSent) json(res, 500, { error: '服务器错误：' + e.message });
    else try { res.end(); } catch (e2) {}
  }
});

server.listen(PORT, () => {
  console.log('服务已启动: http://localhost:' + PORT);
});
