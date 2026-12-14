'use strict';
/**
 * Meta + Telegram Attribution Engine
 * Zero-dependency Node.js (>=18) production server.
 * - Secure admin auth (scrypt + HttpOnly session cookies, roles)
 * - Encrypted credential storage (AES-256-GCM) — tokens never reach the browser
 * - Real visitor / click / verified-join tracking
 * - Unique one-time Telegram invite link per CTA click => exact click->join attribution
 * - Telegram Bot API webhook (+ optional polling) for chat_member join/leave detection
 * - Meta Pixel (browser) + Conversions API (server) with event_id deduplication
 * - Meta Marketing API insights sync, campaign breakdown, Meta-vs-Actual
 * - SSE live pipeline, CSV/PDF reports, backups, audit logs
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { URL } = require('url');

const ROOT = __dirname;
/* Load .env if present (hosting panels like Pterodactyl/Vortexa often can't set custom env vars).
   Real environment variables always win over .env values. */
try {
  for (const line of fs.readFileSync(path.join(ROOT, '.env'), 'utf8').split(/\r?\n/)) {
    const m = line.match(/^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)\s*$/);
    if (m && process.env[m[1]] === undefined) process.env[m[1]] = m[2].replace(/^["']|["']$/g, '');
  }
} catch { /* no .env file — fine */ }
const PUBLIC_DIR = path.join(ROOT, 'public');
const IS_SERVERLESS = !!(process.env.VERCEL || process.env.AWS_LAMBDA_FUNCTION_NAME);
/* Serverless filesystems are read-only except /tmp */
const DATA_DIR = process.env.DATA_DIR || (IS_SERVERLESS ? '/tmp/mt-attribution-data' : path.join(ROOT, 'data'));
const DB_FILE = path.join(DATA_DIR, 'db.json');
/* Pterodactyl-style panels allocate the port as SERVER_PORT */
const PORT = Number(process.env.PORT || process.env.SERVER_PORT || 3000);
const HOST = process.env.HOST || '0.0.0.0';
const PUBLIC_URL = (process.env.PUBLIC_URL || '').replace(/\/+$/, '');
const GRAPH_VERSION = process.env.META_GRAPH_VERSION || 'v21.0';
try { fs.mkdirSync(DATA_DIR, { recursive: true }); } catch { /* read-only fs: Redis storage will be used */ }

/* ---------------- encryption ---------------- */
function loadKey() {
  const env = process.env.ENCRYPTION_KEY;
  if (env) return crypto.createHash('sha256').update(env).digest();
  const keyFile = path.join(DATA_DIR, '.encryption-key');
  if (fs.existsSync(keyFile)) return crypto.createHash('sha256').update(fs.readFileSync(keyFile, 'utf8').trim()).digest();
  const generated = crypto.randomBytes(32).toString('hex');
  try { fs.writeFileSync(keyFile, generated, { mode: 0o600 }); } catch { /* ephemeral key */ }
  console.warn('[warn] ENCRYPTION_KEY not set. Generated a local key — set ENCRYPTION_KEY in production (required on Vercel) and back it up.');
  return crypto.createHash('sha256').update(generated).digest();
}
const ENC_KEY = loadKey();
function encrypt(plain) {
  if (!plain) return '';
  const iv = crypto.randomBytes(12);
  const cipher = crypto.createCipheriv('aes-256-gcm', ENC_KEY, iv);
  const enc = Buffer.concat([cipher.update(String(plain), 'utf8'), cipher.final()]);
  return ['v1', iv.toString('base64'), cipher.getAuthTag().toString('base64'), enc.toString('base64')].join('.');
}
function decrypt(payload) {
  if (!payload) return '';
  try {
    const [, iv, tag, data] = String(payload).split('.');
    const decipher = crypto.createDecipheriv('aes-256-gcm', ENC_KEY, Buffer.from(iv, 'base64'));
    decipher.setAuthTag(Buffer.from(tag, 'base64'));
    return Buffer.concat([decipher.update(Buffer.from(data, 'base64')), decipher.final()]).toString('utf8');
  } catch { return ''; }
}
const sha256 = (s) => crypto.createHash('sha256').update(String(s)).digest('hex');
const uid = (p = '') => p + crypto.randomBytes(9).toString('base64url');
const nowISO = () => new Date().toISOString();

/* ---------------- database (atomic JSON store) ---------------- */
const EMPTY_DB = () => ({
  users: [], sessions: [], bots: [], channels: [], pages: [],
  meta: { pixelId: '', capiTokenEnc: '', adsTokenEnc: '', adAccountId: '', businessId: '', testEventCode: '', testMode: false,
          appId: '', appSecretEnc: '', fbUserTokenEnc: '', fbUserName: '', fbConnectedAt: null, domainVerifyCode: '',
          eventMap: { pageView: 'PageView', click: 'Lead', join: 'CompleteRegistration' },
          capiStatus: 'not_configured', capiCheckedAt: null, capiMessage: '', insightsSyncedAt: null },
  settings: { currency: 'INR', revenuePerJoin: 0, brandName: 'Meta · Telegram Attribution Engine', joinMode: 'direct' },
  visitors: [], clicks: [], joins: [], leaves: [], capiEvents: [],
  urlHistory: [], insights: [], logs: [], media: [], preparedInvites: []
});
let db;
try { db = Object.assign(EMPTY_DB(), JSON.parse(fs.readFileSync(DB_FILE, 'utf8'))); }
catch { db = EMPTY_DB(); }
/* Persistent storage (first configured wins):
   1. MongoDB Atlas — set MONGODB_URI (official driver, installed via package.json).
      State is kept in one document: db MONGODB_DB (default attribution_engine),
      collection app_state, _id "main". Works on Vercel, Vortexa and VPS alike.
   2. Upstash Redis via REST (Vercel Marketplace injects UPSTASH_REDIS_REST_* / KV_REST_API_*).
   3. Atomic JSON file in DATA_DIR (normal server / VPS / Vortexa).
   Without 1 or 2 on serverless, data lives in /tmp and resets on cold starts. */
const MONGODB_URI = process.env.MONGODB_URI || '';
const MONGODB_DB = process.env.MONGODB_DB || 'attribution_engine';
const useMongo = !!MONGODB_URI;
const REDIS_URL = process.env.UPSTASH_REDIS_REST_URL || process.env.KV_REST_API_URL || '';
const REDIS_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || process.env.KV_REST_API_TOKEN || '';
const REDIS_KEY = process.env.REDIS_DB_KEY || 'mt-attribution-db';
const useRedis = !useMongo && !!(REDIS_URL && REDIS_TOKEN);
const useRemote = useMongo || useRedis;
const storageName = useMongo ? 'mongodb' : useRedis ? 'redis' : 'file';
let mongoColl = null;
async function mongoCollection() {
  if (mongoColl) return mongoColl;
  let MongoClient;
  try { ({ MongoClient } = require('mongodb')); }
  catch { throw new Error('mongodb driver not installed — run: npm install'); }
  const client = new MongoClient(MONGODB_URI, { serverSelectionTimeoutMS: 8000 });
  await client.connect();
  mongoColl = client.db(MONGODB_DB).collection('app_state');
  return mongoColl;
}
async function redisCmd(cmd) {
  const res = await fetch(REDIS_URL, { method: 'POST',
    headers: { Authorization: `Bearer ${REDIS_TOKEN}`, 'Content-Type': 'application/json' },
    body: JSON.stringify(cmd), signal: AbortSignal.timeout(10000) });
  const data = await res.json().catch(() => ({}));
  if (!res.ok || data.error) throw new Error(data.error || `Redis error (${res.status})`);
  return data.result;
}
async function loadRemoteDb() {
  if (useMongo) {
    const doc = await (await mongoCollection()).findOne({ _id: 'main' });
    return doc && doc.data ? doc.data : null;
  }
  const raw = await redisCmd(['GET', REDIS_KEY]);
  return raw ? JSON.parse(raw) : null;
}
async function persistRemoteDb(snapshot) {
  if (useMongo) {
    await (await mongoCollection()).replaceOne({ _id: 'main' },
      { _id: 'main', data: JSON.parse(snapshot), updatedAt: new Date() }, { upsert: true });
    return;
  }
  await redisCmd(['SET', REDIS_KEY, snapshot]);
}
let dbLoaded = !useRemote;
async function ensureDbLoaded(force = false) {
  if (!useRemote || (dbLoaded && !force)) return;
  try {
    const data = await loadRemoteDb();
    if (data) { db = Object.assign(EMPTY_DB(), data);
      db.meta = Object.assign(EMPTY_DB().meta, data.meta || {});
      db.settings = Object.assign(EMPTY_DB().settings, data.settings || {});
      if (!Array.isArray(db.media)) db.media = []; if (!Array.isArray(db.preparedInvites)) db.preparedInvites = []; }
    dbLoaded = true;
  } catch (e) { console.error(`[${storageName} load]`, e.message); }
}
let saveTimer = null;
let pendingSave = null;
function save() {
  if (useRemote) {
    const snapshot = JSON.stringify(db);
    pendingSave = (pendingSave || Promise.resolve())
      .then(() => persistRemoteDb(snapshot))
      .catch((e) => console.error(`[${storageName} save]`, e.message));
    return pendingSave;
  }
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    try {
      const tmp = DB_FILE + '.tmp';
      fs.writeFileSync(tmp, JSON.stringify(db, null, 2));
      fs.renameSync(tmp, DB_FILE);
    } catch (e) { console.error('[db save]', e.message); }
  }, 30);
}
async function flushSave() { if (pendingSave) { try { await pendingSave; } catch { /* logged */ } } }
function log(level, action, detail = '') {
  db.logs.unshift({ id: uid('log_'), ts: nowISO(), level, action, detail: String(detail).slice(0, 500) });
  db.logs = db.logs.slice(0, 1000); save();
}

/* ---------------- SSE live pipeline ---------------- */
const sseClients = new Set();
function broadcast(type, payload) {
  const msg = `event: ${type}\ndata: ${JSON.stringify({ type, ts: nowISO(), ...payload })}\n\n`;
  for (const res of sseClients) { try { res.write(msg); } catch { sseClients.delete(res); } }
}

/* ---------------- helpers ---------------- */
function sendJSON(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': Buffer.byteLength(body),
    'X-Content-Type-Options': 'nosniff', 'Referrer-Policy': 'same-origin' });
  res.end(body);
}
function readBody(req, limit = 1024 * 1024) {
  return new Promise((resolve, reject) => {
    let size = 0; const chunks = [];
    req.on('data', (c) => { size += c.length; if (size > limit) { reject(new Error('Body too large')); req.destroy(); } else chunks.push(c); });
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8');
      if (!raw) return resolve({});
      try { resolve(JSON.parse(raw)); } catch { reject(new Error('Invalid JSON body')); }
    });
    req.on('error', reject);
  });
}
function cookies(req) {
  const out = {};
  for (const part of String(req.headers.cookie || '').split(';')) {
    const i = part.indexOf('='); if (i > 0) out[part.slice(0, i).trim()] = decodeURIComponent(part.slice(i + 1).trim());
  }
  return out;
}
function clientIp(req) {
  return String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim().replace('::ffff:', '');
}
const isHttps = (req) => req.headers['x-forwarded-proto'] === 'https' || PUBLIC_URL.startsWith('https://');
function sessionCookie(req, token, maxAge) {
  return `mt_session=${encodeURIComponent(token)}; Path=/; HttpOnly; SameSite=Lax; Max-Age=${maxAge}${isHttps(req) ? '; Secure' : ''}`;
}
function currentUser(req) {
  const token = cookies(req).mt_session;
  if (!token) return null;
  const s = db.sessions.find((x) => x.tokenHash === sha256(token) && x.expiresAt > Date.now());
  if (!s) return null;
  return db.users.find((u) => u.id === s.userId) || null;
}
const publicUser = (u) => u && ({ id: u.id, name: u.name, email: u.email, role: u.role, createdAt: u.createdAt });
function hashPassword(pw) {
  const salt = crypto.randomBytes(16).toString('hex');
  return salt + ':' + crypto.scryptSync(String(pw), salt, 64).toString('hex');
}
function verifyPassword(pw, stored) {
  try {
    const [salt, hash] = String(stored).split(':');
    const calc = crypto.scryptSync(String(pw), salt, 64);
    return crypto.timingSafeEqual(calc, Buffer.from(hash, 'hex'));
  } catch { return false; }
}
/* simple rate limiter */
const rateBuckets = new Map();
function rateLimited(key, max, windowMs) {
  const t = Date.now(); const arr = (rateBuckets.get(key) || []).filter((x) => t - x < windowMs);
  arr.push(t); rateBuckets.set(key, arr);
  return arr.length > max;
}
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const slugify = (s) => String(s || '').toLowerCase().trim().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 60) || uid('page-');
function dateRange(q) {
  const range = q.get('range') || 'all';
  const end = new Date(); let start = null;
  if (range === 'today') { start = new Date(); start.setHours(0, 0, 0, 0); }
  else if (range === '7d') start = new Date(Date.now() - 7 * 864e5);
  else if (range === '30d') start = new Date(Date.now() - 30 * 864e5);
  else if (range === 'custom') {
    start = q.get('from') ? new Date(q.get('from')) : null;
    const to = q.get('to') ? new Date(q.get('to') + 'T23:59:59') : end;
    return { start, end: to, range };
  }
  return { start, end, range };
}
const inRange = (ts, r) => { const t = new Date(ts).getTime(); return (!r.start || t >= r.start.getTime()) && t <= r.end.getTime(); };
const round2 = (n) => Math.round((Number(n) || 0) * 100) / 100;

/* ---------------- Telegram Bot API ---------------- */
async function tg(bot, method, params = {}) {
  const token = decrypt(bot.tokenEnc);
  if (!token) throw new Error('Bot token missing');
  const res = await fetch(`https://api.telegram.org/bot${token}/${method}`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(params),
    signal: AbortSignal.timeout(15000)
  });
  const data = await res.json().catch(() => ({}));
  if (!data.ok) throw new Error(data.description || `Telegram API error (${res.status})`);
  return data.result;
}

/* ---------------- Meta CAPI ---------------- */
async function sendCapiEvent({ eventName, eventId, sourceUrl, visitor, customData = {}, test = false, userData = null }) {
  const record = { id: uid('capi_'), ts: nowISO(), eventName, eventId, sourceUrl: sourceUrl || '',
    visitorId: visitor ? visitor.id : null, status: 'pending', retries: 0, response: '', test: !!test,
    userData: userData || undefined };
  db.capiEvents.unshift(record); db.capiEvents = db.capiEvents.slice(0, 5000); save();
  return deliverCapi(record, { visitor, customData, userData });
}
async function deliverCapi(record, ctx = {}) {
  const token = decrypt(db.meta.capiTokenEnc);
  if (!db.meta.pixelId || !token) {
    record.status = 'skipped'; record.response = 'Pixel ID / CAPI token not configured'; save();
    broadcast('capi', { message: `CAPI ${record.eventName} skipped (not configured)`, status: 'skipped' });
    return record;
  }
  const v = ctx.visitor || db.visitors.find((x) => x.id === record.visitorId);
  const userData = { ...(record.userData || {}), ...(ctx.userData || {}) };
  if (v) {
    if (v.ip) userData.client_ip_address = v.ip;
    if (v.ua) userData.client_user_agent = v.ua;
    if (v.fbp) userData.fbp = v.fbp;
    if (v.fbc) userData.fbc = v.fbc;
    if (v.visitorKey) userData.external_id = [sha256(v.visitorKey)];
  }
  const payload = { data: [{ event_name: record.eventName, event_time: Math.floor(Date.now() / 1000),
    event_id: record.eventId, action_source: 'website', event_source_url: record.sourceUrl || PUBLIC_URL || undefined,
    user_data: userData, custom_data: ctx.customData || {} }] };
  if (db.meta.testEventCode && (record.test || db.meta.testMode)) payload.test_event_code = db.meta.testEventCode;
  try {
    const res = await fetch(`https://graph.facebook.com/${GRAPH_VERSION}/${encodeURIComponent(db.meta.pixelId)}/events?access_token=${encodeURIComponent(token)}`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload),
      signal: AbortSignal.timeout(15000)
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok || data.error) {
      const err = data.error || {};
      throw new Error([err.message, err.error_user_title, err.error_user_msg,
        err.error_subcode ? `subcode ${err.error_subcode}` : ''].filter(Boolean).join(' — ') || `Meta API error (${res.status})`);
    }
    record.status = 'sent'; record.response = `events_received=${data.events_received ?? ''} fbtrace_id=${data.fbtrace_id ?? ''}`;
    db.meta.capiStatus = 'connected'; db.meta.capiCheckedAt = nowISO(); db.meta.capiMessage = 'Last event accepted by Meta';
  } catch (e) {
    record.status = 'failed'; record.response = String(e.message).slice(0, 400);
    db.meta.capiStatus = 'error'; db.meta.capiCheckedAt = nowISO(); db.meta.capiMessage = record.response;
    log('error', 'capi_failed', `${record.eventName}: ${record.response}`);
  }
  save();
  broadcast('capi', { message: `CAPI ${record.eventName} ${record.status}`, status: record.status });
  return record;
}

/* ---------------- analytics ---------------- */
function metrics(r) {
  const visitors = db.visitors.filter((v) => inRange(v.ts, r));
  const clicks = db.clicks.filter((c) => inRange(c.ts, r));
  const joins = db.joins.filter((j) => inRange(j.ts, r) && j.status === 'verified');
  const leaves = db.leaves.filter((l) => inRange(l.ts, r));
  const capi = db.capiEvents.filter((e) => inRange(e.ts, r));
  const insights = db.insights.filter((i) => inRange(i.dateStart || i.syncedAt, r));
  const spend = round2(insights.reduce((s, i) => s + (i.spend || 0), 0));
  const impressions = insights.reduce((s, i) => s + (i.impressions || 0), 0);
  const metaClicks = insights.reduce((s, i) => s + (i.linkClicks || 0), 0);
  const unique = new Set(visitors.map((v) => v.visitorKey)).size;
  const revenue = round2(joins.length * (Number(db.settings.revenuePerJoin) || 0));
  return {
    visitors: visitors.length, uniqueVisitors: unique, telegramClicks: clicks.length,
    verifiedJoins: joins.length, attributedJoins: joins.filter((j) => j.clickId).length,
    unattributedJoins: joins.filter((j) => !j.clickId).length,
    joinRequests: db.joins.filter((j) => inRange(j.ts, r) && j.status === 'join_request').length,
    capiEvents: capi.length, capiSent: capi.filter((e) => e.status === 'sent').length,
    capiFailed: capi.filter((e) => e.status === 'failed').length,
    landingCvr: visitors.length ? round2((clicks.length / visitors.length) * 100) : 0,
    joinCvr: clicks.length ? round2((joins.filter((j) => j.clickId).length / clicks.length) * 100) : 0,
    spend, impressions, metaClicks,
    cpc: metaClicks ? round2(spend / metaClicks) : 0,
    costPerJoin: joins.length ? round2(spend / joins.length) : 0,
    cpa: joins.length ? round2(spend / joins.length) : 0,
    revenue, roas: spend ? round2(revenue / spend) : 0,
    channelLeaves: leaves.length,
    dropoutRate: joins.length ? round2((leaves.length / joins.length) * 100) : 0,
    currency: db.settings.currency, insightsSyncedAt: db.meta.insightsSyncedAt
  };
}
function dailySeries(days = 14) {
  const out = [];
  for (let i = days - 1; i >= 0; i--) {
    const d = new Date(); d.setHours(0, 0, 0, 0); d.setDate(d.getDate() - i);
    const next = new Date(d.getTime() + 864e5);
    const between = (ts) => { const t = new Date(ts); return t >= d && t < next; };
    out.push({ date: d.toISOString().slice(0, 10),
      visitors: db.visitors.filter((v) => between(v.ts)).length,
      clicks: db.clicks.filter((c) => between(c.ts)).length,
      joins: db.joins.filter((j) => between(j.ts) && j.status === 'verified').length,
      leaves: db.leaves.filter((l) => between(l.ts)).length });
  }
  return out;
}
function setupStatus() {
  const botOk = db.bots.some((b) => b.status === 'connected');
  const channelOk = db.channels.some((c) => c.status === 'linked');
  const pageOk = db.pages.some((p) => p.active);
  const metaOk = !!(db.meta.pixelId && db.meta.capiTokenEnc);
  const steps = [
    { key: 'bot', done: botOk, label: botOk ? `Bot Active (${(db.bots.find((b) => b.status === 'connected') || {}).username || ''})` : 'Connect a bot' },
    { key: 'channel', done: channelOk, label: channelOk ? 'Channel Linked' : 'Link a channel' },
    { key: 'page', done: pageOk, label: pageOk ? 'Page Active' : 'Create a landing page' },
    { key: 'meta', done: metaOk, label: metaOk ? 'Meta Connected' : 'Setup Meta' }
  ];
  return { steps, completed: steps.filter((s) => s.done).length, percent: Math.round((steps.filter((s) => s.done).length / 4) * 100) };
}
const publicBot = (b) => ({ id: b.id, name: b.name, username: b.username || '', status: b.status, statusMessage: b.statusMessage || '',
  webhookSet: !!b.webhookSet, webhookUrl: b.webhookUrl || '', pendingUpdates: b.pendingUpdates ?? null,
  webhookError: b.webhookError || '', lastCheckedAt: b.lastCheckedAt || null, createdAt: b.createdAt, hasToken: !!b.tokenEnc });
/* Users often paste a channel ID without the -100 prefix (e.g. 373485962).
   Telegram channel/supergroup IDs are -100 + internal ID, so normalise it. */
function normalizeChatId(raw) {
  const s = String(raw || '').trim();
  if (/^\d{5,}$/.test(s)) return '-100' + s;
  return s;
}
const publicChannel = (c) => ({ id: c.id, name: c.name, chatId: c.chatId, username: c.username || '', inviteLink: c.inviteLink || '',
  botId: c.botId, status: c.status, statusMessage: c.statusMessage || '', memberCount: c.memberCount ?? null,
  lastCheckedAt: c.lastCheckedAt || null, createdAt: c.createdAt });
const publicMeta = () => ({ pixelId: db.meta.pixelId, adAccountId: db.meta.adAccountId, businessId: db.meta.businessId,
  testEventCode: db.meta.testEventCode, testMode: db.meta.testMode, eventMap: db.meta.eventMap,
  hasCapiToken: !!db.meta.capiTokenEnc, hasAdsToken: !!db.meta.adsTokenEnc,
  appId: db.meta.appId || '', hasAppSecret: !!db.meta.appSecretEnc,
  fbConnected: !!db.meta.fbUserTokenEnc, fbUserName: db.meta.fbUserName || '',
  fbConnectedAt: db.meta.fbConnectedAt || null, domainVerifyCode: db.meta.domainVerifyCode || '',
  capiStatus: db.meta.capiStatus, capiCheckedAt: db.meta.capiCheckedAt, capiMessage: db.meta.capiMessage,
  insightsSyncedAt: db.meta.insightsSyncedAt });

const BOT_UA = /(bot|crawler|spider|facebookexternalhit|meta-external|headless|lighthouse|pingdom|uptimerobot|curl|wget|python-requests)/i;
const isBotUa = (ua) => BOT_UA.test(String(ua || ''));

/* ---------------- Telegram join/leave processing ---------------- */
async function processTelegramUpdate(bot, update) {
  const handle = async (kind, payload) => {
    if (!payload || !payload.chat) return;
    const chatId = String(payload.chat.id);
    const channel = db.channels.find((c) => String(c.chatId) === chatId) ||
      (payload.chat.username && db.channels.find((c) => (c.username || '').replace('@', '').toLowerCase() === String(payload.chat.username).toLowerCase()));
    const user = (payload.new_chat_member && payload.new_chat_member.user) || payload.from || {};
    const inviteLink = payload.invite_link && payload.invite_link.invite_link;
    let click = inviteLink ? db.clicks.find((c) => c.inviteLink === inviteLink) : null;
    /* Join-request flow: after admin approval, Telegram's chat_member update may not
       repeat the invite link. Fall back to this user's earlier join_request record,
       which captured the exact click — attribution stays exact either way. */
    if (!click && kind === 'join' && user.id) {
      const req = db.joins.find((j) => j.userHash === sha256('tg:' + user.id) && j.chatId === chatId &&
        j.clickId && ['join_request', 'approved'].includes(j.status) &&
        Date.now() - new Date(j.ts).getTime() < 7 * 86400 * 1000);
      if (req) click = db.clicks.find((c) => c.id === req.clickId) || null;
    }
    const visitor = click ? db.visitors.find((v) => v.id === click.visitorId) : null;
    const userHash = user.id ? sha256('tg:' + user.id) : '';
    if (kind === 'join' || kind === 'join_request') {
      const dup = db.joins.find((j) => j.userHash === userHash && j.chatId === chatId &&
        Date.now() - new Date(j.ts).getTime() < 10 * 60 * 1000 && j.status === (kind === 'join' ? 'verified' : 'join_request'));
      if (dup) return;
      const join = { id: uid('join_'), ts: nowISO(), chatId, channelId: channel ? channel.id : null, botId: bot.id,
        userHash, telegramUserId: user.id || null, username: user.username || '', status: kind === 'join' ? 'verified' : 'join_request',
        clickId: click ? click.id : null, visitorId: visitor ? visitor.id : null,
        pageId: click ? click.pageId : null, inviteLink: inviteLink || '',
        attribution: click ? 'exact_invite_link' : 'unattributed' };
      db.joins.unshift(join); save();
      broadcast(kind === 'join' ? 'join' : 'join_request',
        { message: kind === 'join' ? `Verified join${click ? ' (attributed to click)' : ' (unattributed)'}` : 'Join request received', status: join.status });
      log('info', kind, `chat=${chatId} attributed=${!!click}`);
      if (kind === 'join') {
        /* STRICT conversion rule: CompleteRegistration is sent ONLY for a join that
           (a) Telegram confirmed via chat_member, (b) matches a unique one-time invite
           link from a recorded landing-page click, (c) is not a repeat join by the
           same Telegram user in this channel within 24h, and (d) still shows as a
           member on a getChatMember re-check when that check succeeds.
           Unattributed joins are recorded in the dashboard but never sent to Meta. */
        const repeatJoin = db.joins.some((j) => j.id !== join.id && j.userHash === userHash && j.chatId === chatId &&
          j.status === 'verified' && Date.now() - new Date(j.ts).getTime() < 24 * 3600 * 1000);
        let stillMember = null;
        if (user.id) {
          try { const m = await tg(bot, 'getChatMember', { chat_id: chatId, user_id: user.id });
            stillMember = ['member', 'administrator', 'creator', 'restricted'].includes(m.status);
          } catch (e) { log('warn', 'member_recheck_failed', String(e.message).slice(0, 200)); }
        }
        join.membershipRecheck = stillMember === null ? 'unavailable' : (stillMember ? 'member' : 'not_member');
        if (!click || !visitor) { join.capiStatus = 'blocked_unattributed'; log('warn', 'capi_join_blocked', 'unattributed join not sent to Meta'); }
        else if (repeatJoin) { join.capiStatus = 'blocked_repeat_join_24h'; log('warn', 'capi_join_blocked', 'repeat join within 24h not sent to Meta'); }
        else if (stillMember === false) { join.capiStatus = 'blocked_not_member_on_recheck'; log('warn', 'capi_join_blocked', 'getChatMember re-check says not a member'); }
        else {
          join.capiStatus = 'sent';
          await sendCapiEvent({ eventName: db.meta.eventMap.join || 'CompleteRegistration',
            eventId: 'join_' + join.id, sourceUrl: PUBLIC_URL, visitor,
            customData: { content_name: channel ? channel.name : 'Telegram Channel', attribution: join.attribution } });
        }
        save();
      }
    } else if (kind === 'leave') {
      db.leaves.unshift({ id: uid('leave_'), ts: nowISO(), chatId, channelId: channel ? channel.id : null,
        botId: bot.id, userHash, username: user.username || '' });
      save(); broadcast('leave', { message: 'Channel leave detected', status: 'leave' });
      log('info', 'leave', `chat=${chatId}`);
    }
  };
  if (update.chat_join_request) await handle('join_request', update.chat_join_request);
  if (update.chat_member) {
    const oldS = update.chat_member.old_chat_member && update.chat_member.old_chat_member.status;
    const newS = update.chat_member.new_chat_member && update.chat_member.new_chat_member.status;
    const wasIn = ['member', 'administrator', 'creator', 'restricted'].includes(oldS);
    const isIn = ['member', 'administrator', 'creator', 'restricted'].includes(newS);
    if (!wasIn && isIn) await handle('join', update.chat_member);
    else if (wasIn && !isIn) await handle('leave', update.chat_member);
  }
  if (update.my_chat_member) {
    const chatId = String(update.my_chat_member.chat.id);
    const ch = db.channels.find((c) => String(c.chatId) === chatId);
    if (ch) {
      const st = update.my_chat_member.new_chat_member.status;
      ch.status = st === 'administrator' ? 'linked' : 'error';
      ch.statusMessage = st === 'administrator' ? 'Bot is admin' : `Bot status in channel: ${st} (needs admin)`;
      ch.lastCheckedAt = nowISO(); save();
    }
  }
}
/* optional polling fallback (when no public webhook URL) */
const pollingBots = new Set();
async function pollBot(bot) {
  if (pollingBots.has(bot.id)) return;
  pollingBots.add(bot.id);
  let offset = bot.updateOffset || 0;
  while (pollingBots.has(bot.id)) {
    try {
      const updates = await tg(bot, 'getUpdates', { offset, timeout: 25, allowed_updates: ['chat_member', 'chat_join_request', 'my_chat_member'] });
      for (const u of updates) { offset = u.update_id + 1; bot.updateOffset = offset; await processTelegramUpdate(bot, u); }
      save();
    } catch (e) { log('error', 'telegram_poll', e.message); await new Promise((r) => setTimeout(r, 5000)); }
  }
}


/* ---------------- Smart diagnostics brain (Tanglish explanations) ----------------
   Rule-based expert system: every known Meta/Telegram/tracking failure is mapped
   to a plain-Tanglish explanation + exact fix steps, so the panel never shows
   only a technical error code. */
function explainError(raw) {
  const msg = String(raw || '');
  const rules = [
    [/oauth|access token.*(expired|invalid)|session has expired|code.?190|error validating/i,
      'Access token expire aayiduchu illa invalid machi',
      ['Events Manager → Pixel → Settings → Conversions API → pudhu token generate pannu',
       'Panel → Pixel & CAPI Settings-la pudhu token paste panni Save pannu',
       'Send Test Event click panni Processed varudha-nu check pannu']],
    [/ads_read|ads_management|permission|not granted|\(#200\)|\(#10\)/i,
      'Indha token-ku thevaiyaana permission illa machi',
      ['Business Settings → System Users → attribution-engine select pannu',
       'Ad account assign panni ads_read permission-oda pudhu token generate pannu',
       'Panel → Ads Access Token field-la paste panni Save pannu']],
    [/invalid parameter|\(#100\)|user_data/i,
      'Meta-ku anupina event data-la edho missing machi',
      ['Pixel ID correct-a irukka-nu check pannu',
       'Test Mode ON panni Send Test Event anuppu, Events Manager-la varudha paar',
       'Varalana CAPI Event Logs-la exact error paathu fix pannu']],
    [/rate limit|too many|\(#17\)|\(#4\)|\(#613\)/i,
      'Meta konja neram request limit vechirukku machi',
      ['10-15 nimisham wait pannu', 'Apram marubadiyum try pannu, adikkadi click pannadha']],
    [/chat not found|bot.*not.*admin|not enough rights|administrator/i,
      'Bot channel-la admin illa, illa channel ID thappu machi',
      ['Telegram channel → Administrators → bot-a admin-a add pannu',
       '"Invite users via link" permission ON pannu',
       'Panel → Telegram Channels → Verify Admin click pannu']],
    [/webhook/i,
      'Bot webhook set aagala machi, adhaan join detect aagadhu',
      ['Panel → Telegram Bots → Set Webhook click pannu',
       'Webhook health "active" nu varudha-nu check pannu']],
    [/invite link|createChatInviteLink/i,
      'Unique invite link create panna mudiyala machi',
      ['Bot channel admin-a irukka-nu check pannu',
       '"Invite users via link" permission irukkanum']],
  ];
  for (const [re, title, steps] of rules)
    if (re.test(msg)) return { title, steps, raw: msg.slice(0, 300) };
  return { title: 'Oru error vandhirukku machi, details keezha irukku',
    steps: ['Error message-a full-a padi', 'Settings correct-a irukka-nu check pannu',
            'Marubadiyum try pannu, varalana screenshot anuppu'],
    raw: msg.slice(0, 300) };
}

async function graphGet(pathWithQuery, token) {
  const sep = pathWithQuery.includes('?') ? '&' : '?';
  const res = await fetch(`https://graph.facebook.com/${GRAPH_VERSION}/${pathWithQuery}${sep}access_token=${encodeURIComponent(token)}`,
    { signal: AbortSignal.timeout(20000) });
  const data = await res.json().catch(() => ({}));
  if (!res.ok || data.error) {
    const e = data.error || {};
    const err = new Error([e.message, e.error_user_title, e.error_user_msg].filter(Boolean).join(' — ') || `Meta API error (${res.status})`);
    err.metaCode = e.code; throw err;
  }
  return data;
}

/* Full health check: returns Tanglish checks with status ok/warn/error + fix steps. */
function runDiagnostics() {
  const checks = [];
  const add = (id, title, status, detail, steps = []) => checks.push({ id, title, status, detail, steps });
  const today = (ts) => ts && new Date(ts).toDateString() === new Date().toDateString();
  // Storage
  add('storage', 'Database storage', storageName === 'file' && IS_SERVERLESS ? 'warn' : 'ok',
    storageName === 'mongodb' ? 'MongoDB Atlas-la data safe-a save aagudhu machi.'
      : storageName === 'redis' ? 'Upstash Redis-la data save aagudhu machi.'
      : 'Local file-la data irukku machi.',
    storageName === 'file' && IS_SERVERLESS ? ['MONGODB_URI environment variable set pannu, illana data reset aagalam'] : []);
  // Bot + webhook
  if (!db.bots.length) add('bot', 'Telegram Bot', 'error', 'Bot innum connect pannala machi.',
    ['BotFather-la bot create pannu', 'Panel → Telegram Bots → token add pannu', 'Set Webhook click pannu']);
  else for (const b of db.bots) {
    add('bot-' + b.id, `Bot @${b.username || b.name || ''}`,
      b.webhookActive ? 'ok' : 'error',
      b.webhookActive ? 'Bot connect aayiduchu, webhook active. Join/leave ellaam detect aagum machi.'
        : 'Bot irukku aana webhook active illa machi. Join detect aagadhu!',
      b.webhookActive ? [] : ['Panel → Telegram Bots → Set Webhook click pannu']);
  }
  // Channels
  if (!db.channels.length) add('channel', 'Telegram Channel', 'error', 'Channel innum link pannala machi.',
    ['Panel → Telegram Channels → channel add pannu', 'Bot-a channel admin aakku', 'Verify Admin click pannu']);
  else for (const c of db.channels) {
    const ok = c.status === 'linked';
    add('ch-' + c.id, `Channel ${c.name || ''}`, ok ? 'ok' : 'error',
      ok ? `Bot admin, join/leave tracking active machi. Members: ${c.memberCount ?? '—'}.`
         : `Channel problem: ${c.statusMessage || c.status} machi.`,
      ok ? [] : explainError(c.statusMessage || 'bot not admin').steps);
  }
  // Landing pages
  const activePages = db.pages.filter((x) => x.active);
  add('pages', 'Landing Page', activePages.length ? 'ok' : 'error',
    activePages.length ? `${activePages.length} landing page live-la irukku machi: ${activePages.map((x) => '/p/' + x.slug).join(', ')}`
      : 'Active landing page illa machi, ad link work aagadhu!',
    activePages.length ? [] : ['Panel → Landing Pages → page create panni Active pannu']);
  // Pixel + CAPI
  if (!db.meta.pixelId) add('pixel', 'Meta Pixel', 'error', 'Pixel ID innum add pannala machi.',
    ['Events Manager-la Pixel create pannu', 'Panel → Pixel & CAPI Settings-la Pixel ID podu']);
  else if (!db.meta.capiTokenEnc) add('pixel', 'Meta Pixel + CAPI', 'warn',
    'Pixel ID irukku aana CAPI token illa machi. Browser event mattum dhaan pogum, sila events miss aagalam.',
    ['Events Manager → Settings → Conversions API → token generate pannu',
     'Panel → Pixel & CAPI Settings-la paste panni Save pannu']);
  else {
    const lastSent = db.capiEvents.find((e) => e.status === 'sent' && !e.test);
    const recentFail = db.capiEvents.filter((e) => e.status === 'failed' && today(e.ts));
    add('pixel', 'Meta Pixel + CAPI', recentFail.length ? 'warn' : 'ok',
      `Pixel connect aayiduchu machi.${lastSent ? ` Last event Meta accept pannadhu: ${lastSent.eventName} (${new Date(lastSent.ts).toLocaleString('en-IN')}).` : ' Innum oru real event-um pogala.'}` +
      (recentFail.length ? ` Innaikku ${recentFail.length} event fail aayirukku.` : ''),
      recentFail.length ? explainError(recentFail[0].response).steps : []);
  }
  // Test mode trap
  if (db.meta.testMode) add('testmode', 'Test Mode ON-la irukku!', 'error',
    'Test Mode ON-la irundha real user events ellaam test-la dhaan pogum machi, ad optimization-ku use aagadhu!',
    ['Panel → Pixel & CAPI Settings → Test Mode OFF pannu', 'Save Settings click pannu']);
  // Event mapping sanity
  const em = db.meta.eventMap || {};
  add('mapping', 'Event Mapping', em.join === 'CompleteRegistration' ? 'ok' : 'warn',
    `PageView → ${em.pageView}, Click → ${em.click}, Verified Join → ${em.join} machi.` +
    (em.join === 'CompleteRegistration' ? '' : ' Join event CompleteRegistration illa, ad set-layum adhe event select pannanum.'),
    em.join === 'CompleteRegistration' ? [] : ['Verified join event-a CompleteRegistration-a maathu',
      'Ads Manager ad set-layum CompleteRegistration select pannu']);
  // Lead vs join mismatch (wrong ad-set optimisation detector)
  const leadsToday = db.capiEvents.filter((e) => today(e.ts) && e.eventName === (em.click || 'Lead') && e.status === 'sent' && !e.test).length;
  const joinsToday = db.joins.filter((j) => today(j.ts) && j.status === 'verified').length;
  if (leadsToday >= 3 && joinsToday === 0)
    add('mismatch', 'Clicks varudhu, joins varala!', 'warn',
      `Innaikku ${leadsToday} peru Join button click pannirukaanga aana orutharum channel join pannala machi. Ad set Lead event-la optimize aana ippadi dhaan aagum.`,
      ['Ads Manager → ad set duplicate pannu',
       'Conversion event CompleteRegistration select pannu',
       'Pazhaya Lead ad set-a pause pannu']);
  else if (leadsToday || joinsToday)
    add('mismatch', 'Click → Join funnel', 'ok',
      `Innaikku ${leadsToday} clicks, ${joinsToday} verified joins machi.`);
  // Invite link failures
  const inviteFails = db.clicks.filter((c) => today(c.ts) && c.inviteError && /not fully configured|failed/i.test(c.inviteError) && !c.inviteLink);
  if (inviteFails.length) add('invite', 'Unique invite link problem', 'error',
    `Innaikku ${inviteFails.length} click-ku unique invite link create aagala machi. Andha users join pannalum conversion count aagadhu!`,
    explainError('invite link').steps);
  // Ads token / spend sync
  add('ads-token', 'Ad Spend Sync (ads_read token)', db.meta.adsTokenEnc ? 'ok' : 'warn',
    db.meta.adsTokenEnc ? 'Ads token save aayirukku machi, spend sync panna mudiyum.'
      : 'Ads token innum illa machi. Tracking work aagum, aana ad spend dashboard-la automatic-a varadhu.',
    db.meta.adsTokenEnc ? [] : ['Meta account mobile number verify pannu',
      'Business Settings → System Users → ads_read token generate pannu',
      'Panel → Ads Access Token-la paste pannu']);
  add('join-mode', 'Join Method', 'ok',
    db.settings.joinMode === 'request'
      ? 'Join Request mode ON machi. User request anuppuvan, nee approve pannina dhaan join aavan. Conversion approve-ku apram dhaan count aagum.'
      : 'Direct Join mode machi. Click pannina udane channel join aayiduvanga — paid ads-ku idhu dhaan best conversion.');
  // Facebook connect
  add('fb-connect', 'Facebook Account Connect', db.meta.fbUserTokenEnc ? 'ok' : 'warn',
    db.meta.fbUserTokenEnc ? `Facebook connect aayirukku machi (${db.meta.fbUserName || 'account'}).`
      : 'Facebook account innum website-oda connect pannala machi. Connect pannita Pixel/Ad account ellaam one-click-la select pannalam.',
    db.meta.fbUserTokenEnc ? [] : ['Meta App ID + App Secret panel-la podu',
      'Connect Facebook button click panni login pannu']);
  const score = Math.round(100 * checks.filter((c) => c.status === 'ok').length / Math.max(1, checks.length));
  return { score, checks, generatedAt: nowISO() };
}

/* ---------------- landing page ---------------- */
function landingHTML(page) {
  const channel = db.channels.find((c) => c.id === page.channelId);
  const pixelId = db.meta.pixelId;
  const accent = /^#[0-9a-fA-F]{6}$/.test(page.accent || '') ? page.accent : '#0a84ff';
  return `<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>${esc(page.headline || page.name)}</title>
<meta name="description" content="${esc(page.description || '')}">
${db.meta.domainVerifyCode ? `<meta name="facebook-domain-verification" content="${esc(db.meta.domainVerifyCode)}">` : ''}
<style>
*{box-sizing:border-box}
body{margin:0;font-family:-apple-system,"Segoe UI",Roboto,Inter,Arial,sans-serif;color:#0f172a;min-height:100vh;
display:flex;align-items:center;justify-content:center;padding:22px 16px 110px;overflow-x:hidden;
background:radial-gradient(700px 420px at 90% -5%,#d9efff 0,transparent 60%),
radial-gradient(650px 420px at -10% 105%,#d8f7e6 0,transparent 60%),
linear-gradient(165deg,#ffffff,#f4fbf7 55%,#eef6ff)}
.orb{position:fixed;border-radius:50%;filter:blur(46px);opacity:.55;pointer-events:none;animation:float 9s ease-in-out infinite}
.orb.a{width:260px;height:260px;background:#bfe3ff;top:-70px;right:-50px}
.orb.b{width:220px;height:220px;background:#bbf2d2;bottom:-60px;left:-40px;animation-delay:-4s}
@keyframes float{0%,100%{transform:translateY(0)}50%{transform:translateY(-22px)}}
.card{position:relative;background:rgba(255,255,255,.92);backdrop-filter:blur(16px);max-width:470px;width:100%;
border:1px solid rgba(226,238,248,.9);border-radius:30px;padding:38px 30px 30px;text-align:center;
box-shadow:0 34px 80px rgba(15,42,80,.16);animation:rise .6s ease both}
@keyframes rise{from{opacity:0;transform:translateY(18px)}to{opacity:1;transform:none}}
.logo-wrap{position:relative;width:96px;height:96px;margin:0 auto 18px}
.logo{width:96px;height:96px;border-radius:50%;object-fit:cover;display:block;background:#e8f5ee;
border:4px solid #fff;box-shadow:0 16px 36px rgba(10,157,88,.3)}
.logo-fallback{width:96px;height:96px;border-radius:50%;display:grid;place-items:center;font-size:42px;color:#fff;
background:linear-gradient(140deg,#0a84ff,#12b76a);border:4px solid #fff;box-shadow:0 16px 36px rgba(10,132,255,.35)}
.live-dot{position:absolute;right:4px;bottom:6px;width:20px;height:20px;border-radius:50%;background:#22c55e;border:3.5px solid #fff;
box-shadow:0 0 0 0 rgba(34,197,94,.55);animation:pulse 1.8s infinite}
@keyframes pulse{70%{box-shadow:0 0 0 13px rgba(34,197,94,0)}100%{box-shadow:0 0 0 0 rgba(34,197,94,0)}}
.badge{display:inline-flex;align-items:center;gap:6px;background:linear-gradient(90deg,#e7f8ee,#e8f3ff);color:#0a7a43;
font-weight:800;font-size:12px;letter-spacing:.04em;padding:7px 15px;border-radius:999px;margin-bottom:16px}
h1{font-size:29px;line-height:1.22;margin:0 0 12px;letter-spacing:-.01em}
p{color:#475569;line-height:1.65;margin:0 0 24px;white-space:pre-line;font-size:15.5px}
.cta{position:relative;display:block;width:100%;border:0;cursor:pointer;overflow:hidden;color:#fff;
background:linear-gradient(135deg,${accent},#12b76a);font-size:18.5px;font-weight:850;padding:18px;border-radius:18px;
box-shadow:0 18px 38px rgba(18,183,106,.38);transition:transform .15s,box-shadow .15s}
.cta:hover{transform:translateY(-2px);box-shadow:0 24px 46px rgba(18,183,106,.45)}
.cta:active{transform:scale(.98)}.cta[disabled]{opacity:.65}
.cta::after{content:'';position:absolute;top:0;left:-70%;width:45%;height:100%;
background:linear-gradient(100deg,transparent,rgba(255,255,255,.5),transparent);animation:shine 2.6s infinite}
@keyframes shine{to{left:130%}}
.trust{display:flex;justify-content:center;gap:8px;flex-wrap:wrap;margin-top:20px}
.trust span{font-size:12px;font-weight:700;color:#475569;background:#f4f8fc;border:1px solid #e5edf5;
padding:6px 12px;border-radius:999px}
.sub{font-size:13px;color:#94a3b8;margin-top:16px;line-height:1.5}
#consent{position:fixed;left:14px;right:14px;bottom:14px;max-width:640px;margin:auto;background:rgba(15,23,42,.96);
color:#e2e8f0;border-radius:18px;padding:16px;font-size:13px;line-height:1.55;box-shadow:0 18px 40px rgba(0,0,0,.3);display:none;z-index:9}
#consent button{border:0;border-radius:10px;padding:9px 16px;font-weight:700;cursor:pointer;margin-left:8px}
#accept{background:#22c55e;color:#fff}#decline{background:#334155;color:#e2e8f0}
@media(max-width:480px){.card{padding:30px 22px 26px;border-radius:26px}h1{font-size:25px}}
</style></head><body>
<link rel="preconnect" href="https://t.me"><div class="orb a"></div><div class="orb b"></div>
<main class="card">
<div class="logo-wrap">${page.logoUrl ? `<img class="logo" src="${esc(page.logoUrl)}" alt="">` : '<div class="logo-fallback">✈</div>'}<span class="live-dot"></span></div>
${page.badge ? `<span class="badge">● ${esc(page.badge)}</span>` : ''}
<h1>${esc(page.headline || page.name)}</h1>
<p>${esc(page.description || '')}</p>
<button class="cta" id="joinBtn">${esc(page.ctaText || 'Join Telegram Channel')} →</button>
<div class="sub" id="countdown" style="font-weight:700;color:#0a7a43"></div>
<a id="fallbackLink" href="#" target="_blank" rel="noopener" style="display:none;margin-top:12px;font-weight:800;color:#0a7a43;text-decoration:underline">Telegram open aagala-na, inga click pannunga →</a>
<div class="trust"><span>✓ Free to join</span><span>✓ Instant access</span>${channel && channel.memberCount ? `<span>👥 ${Number(channel.memberCount).toLocaleString('en-IN')} members</span>` : ''}</div>
<div class="sub">${esc(channel ? channel.name : '')}${page.footerText ? ' · ' + esc(page.footerText) : ''}</div>
</main>
<div id="consent">We use cookies and tracking pixels to measure ad performance and count verified channel joins.
<span style="float:right"><button id="decline">Decline</button><button id="accept">Accept</button></span></div>
<script>
(function(){
 var slug=${JSON.stringify(page.slug)}, pixelId=${JSON.stringify(pixelId || '')};
 var q=new URLSearchParams(location.search);
 var utm={}; ['utm_source','utm_medium','utm_campaign','utm_content','utm_term','campaign_id','adset_id','ad_id'].forEach(function(k){ if(q.get(k)) utm[k]=q.get(k); });
 var visitorId=null, consent=localStorage.getItem('mt_consent');
 function cookie(n){var m=document.cookie.match(new RegExp('(^| )'+n+'=([^;]+)'));return m?decodeURIComponent(m[2]):'';}
 function loadPixel(eventId){
   if(!pixelId||consent!=='yes'||window.fbq) return;
   !function(f,b,e,v,n,t,s){if(f.fbq)return;n=f.fbq=function(){n.callMethod?n.callMethod.apply(n,arguments):n.queue.push(arguments)};if(!f._fbq)f._fbq=n;n.push=n;n.loaded=!0;n.version='2.0';n.queue=[];t=b.createElement(e);t.async=!0;t.src=v;s=b.getElementsByTagName(e)[0];s.parentNode.insertBefore(t,s)}(window,document,'script','https://connect.facebook.net/en_US/fbevents.js');
   fbq('init',pixelId); fbq('track','PageView',{},{eventID:eventId});
 }
 function trackVisit(){
   fetch('/api/track/visit',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({
     slug:slug,utm:utm,fbclid:q.get('fbclid')||'',fbp:cookie('_fbp'),fbc:cookie('_fbc'),
     consent:consent==='yes',referrer:document.referrer})})
   .then(function(r){return r.json()}).then(function(d){ visitorId=d.visitorId; loadPixel(d.eventId); }).catch(function(){});
 }
 if(consent===null){ document.getElementById('consent').style.display='block'; }
 document.getElementById('accept').onclick=function(){consent='yes';localStorage.setItem('mt_consent','yes');document.getElementById('consent').style.display='none';trackVisit();};
 document.getElementById('decline').onclick=function(){consent='no';localStorage.setItem('mt_consent','no');document.getElementById('consent').style.display='none';trackVisit();};
 if(consent!==null) trackVisit();
 /* INSTANT REDIRECT: pre-create the unique invite link in the background while
    the user reads the page, so the Join click redirects with zero waiting. */
 var prepared=null, joined=false;
 fetch('/api/track/prepare',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({slug:slug})})
 .then(function(r){return r.json()}).then(function(d){ if(d&&d.redirectUrl) prepared=d; }).catch(function(){});
 function openTelegram(url){
   /* Mobile: try Telegram app deep link first, fall back to https link.
      If the in-app browser (FB/IG) shows a blank page / blocks redirect,
      a manual fallback link appears so the user is never stuck. */
   var fb=document.getElementById('fallbackLink');
   fb.href=url;
   setTimeout(function(){ if(!document.hidden){ fb.style.display='inline-block';
     document.getElementById('countdown').textContent=''; } },2500);
   var m=url.match(/t\.me\/(\+|joinchat\/)([A-Za-z0-9_-]+)/);
   var isMobile=/Android|iPhone|iPad/i.test(navigator.userAgent);
   if(isMobile&&m){
     location.href='tg://join?invite='+m[2];
     setTimeout(function(){ if(!document.hidden) location.href=url; },1200);
   } else {
     location.href=url;
   }
 }
 function goTelegram(){
   if(joined) return; joined=true;
   var btn=document.getElementById('joinBtn'); btn.disabled=true; btn.textContent='Opening Telegram…';
   var payload=JSON.stringify({slug:slug,visitorId:visitorId,utm:utm,fbclid:q.get('fbclid')||'',
     preparedId:prepared?prepared.preparedId:''});
   if(prepared&&prepared.redirectUrl){
     /* tracking fires in background via beacon — redirect happens NOW */
     try{ navigator.sendBeacon('/api/track/click',new Blob([payload],{type:'application/json'})); }catch(e){}
     if(window.fbq&&consent==='yes') fbq('track','Lead',{},{eventID:prepared.eventId});
     openTelegram(prepared.redirectUrl); return;
   }
   fetch('/api/track/click',{method:'POST',headers:{'Content-Type':'application/json'},body:payload,keepalive:true})
   .then(function(r){return r.json()}).then(function(d){
     if(window.fbq&&consent==='yes') fbq('track',d.pixelEvent||'Lead',{},{eventID:d.eventId});
     openTelegram(d.redirectUrl);
   }).catch(function(){ joined=false; btn.disabled=false; btn.textContent='Try Again'; });
 }
 document.getElementById('joinBtn').onclick=goTelegram;
 /* 5-second auto redirect with visible countdown; manual click skips the wait */
 var secs=5, cd=document.getElementById('countdown');
 function tick(){
   if(joined) return;
   if(secs<=0){ cd.textContent='Opening Telegram…'; goTelegram(); return; }
   cd.textContent='⏳ Telegram-ku automatic-a pogum: '+secs+'s';
   secs--; setTimeout(tick,1000);
 }
 tick();
})();
</script></body></html>`;
}

/* ---------------- reports ---------------- */
function csvEscape(v) { const s = String(v ?? ''); return /[",\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s; }
function toCSV(rows) { return rows.map((r) => r.map(csvEscape).join(',')).join('\n'); }
function simplePDF(title, lines) {
  const escPdf = (s) => String(s).replace(/\\/g, '\\\\').replace(/\(/g, '\\(').replace(/\)/g, '\\)');
  let content = `BT /F1 18 Tf 50 790 Td (${escPdf(title)}) Tj ET\n`;
  let y = 755;
  for (const line of lines.slice(0, 42)) { content += `BT /F1 11 Tf 50 ${y} Td (${escPdf(line)}) Tj ET\n`; y -= 17; }
  const objects = [
    '<< /Type /Catalog /Pages 2 0 R >>',
    '<< /Type /Pages /Kids [3 0 R] /Count 1 >>',
    '<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >>',
    `<< /Length ${Buffer.byteLength(content)} >>\nstream\n${content}endstream`,
    '<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>'
  ];
  let pdf = '%PDF-1.4\n'; const offsets = [];
  objects.forEach((o, i) => { offsets.push(Buffer.byteLength(pdf)); pdf += `${i + 1} 0 obj\n${o}\nendobj\n`; });
  const xref = Buffer.byteLength(pdf);
  pdf += `xref\n0 ${objects.length + 1}\n0000000000 65535 f \n` +
    offsets.map((o) => String(o).padStart(10, '0') + ' 00000 n ').join('\n') +
    `\ntrailer << /Size ${objects.length + 1} /Root 1 0 R >>\nstartxref\n${xref}\n%%EOF`;
  return Buffer.from(pdf);
}

/* ---------------- HTTP server ---------------- */
const MIME = { '.html': 'text/html', '.css': 'text/css', '.js': 'text/javascript', '.svg': 'image/svg+xml', '.png': 'image/png', '.ico': 'image/x-icon' };
async function handleRequest(req, res) {
  const url = new URL(req.url, 'http://localhost');
  const p = url.pathname;
  const method = req.method;
  try {
    /* Serverless instances don't share memory: reload fresh state from Redis per request */
    if (useRemote && p !== '/api/stream') await ensureDbLoaded(true);
    else await ensureDbLoaded();
    /* health + public landing */
    if (p === '/health') return sendJSON(res, 200, { ok: true, ts: nowISO(), storage: storageName, serverless: IS_SERVERLESS });
    if (method === 'GET' && p.startsWith('/p/')) {
      const page = db.pages.find((x) => x.slug === decodeURIComponent(p.slice(3)));
      if (!page || !page.active) { res.writeHead(404, { 'Content-Type': 'text/html' }); return res.end('<h1>Page not found or inactive</h1>'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'X-Content-Type-Options': 'nosniff' });
      return res.end(landingHTML(page));
    }
    /* public tracking */
    if (method === 'POST' && p === '/api/track/visit') {
      if (rateLimited('visit:' + clientIp(req), 120, 60000)) return sendJSON(res, 429, { error: 'Too many requests' });
      const b = await readBody(req);
      const page = db.pages.find((x) => x.slug === b.slug && x.active);
      if (!page) return sendJSON(res, 404, { error: 'Landing page not found' });
      const jar = cookies(req);
      const visitorKey = jar.mt_vid || uid('vid_');
      const eventId = uid('pv_');
      const visitor = { id: uid('vis_'), visitorKey, pageId: page.id, ts: nowISO(),
        utm: b.utm || {}, fbclid: b.fbclid || '', fbp: b.fbp || '', fbc: b.fbc || (b.fbclid ? `fb.1.${Date.now()}.${b.fbclid}` : ''),
        ip: clientIp(req), ipHash: sha256(clientIp(req)), ua: String(req.headers['user-agent'] || '').slice(0, 300),
        referrer: String(b.referrer || '').slice(0, 300), consent: !!b.consent, eventId };
      db.visitors.unshift(visitor); db.visitors = db.visitors.slice(0, 100000); save();
      broadcast('visitor', { message: `New visitor on ${page.name}`, status: 'visitor' });
      if (visitor.consent) { const cp = sendCapiEvent({ eventName: db.meta.eventMap.pageView || 'PageView', eventId,
        sourceUrl: (PUBLIC_URL || '') + '/p/' + page.slug, visitor, customData: { content_name: page.name } }).catch(() => {});
        if (IS_SERVERLESS) await cp; }
      res.setHeader('Set-Cookie', `mt_vid=${encodeURIComponent(visitorKey)}; Path=/; Max-Age=${180 * 86400}; SameSite=Lax${isHttps(req) ? '; Secure' : ''}`);
      return sendJSON(res, 200, { visitorId: visitor.id, eventId, pixelId: db.meta.pixelId || null });
    }

    if (method === 'POST' && p === '/api/track/prepare') {
      /* Pre-creates the one-time invite link so the Join click is instant.
         No click/Lead is recorded here — that happens only on the real click. */
      if (rateLimited('prepare:' + clientIp(req), 60, 60000)) return sendJSON(res, 429, { error: 'Too many requests' });
      const b = await readBody(req);
      const page = db.pages.find((x) => x.slug === b.slug && x.active);
      if (!page) return sendJSON(res, 404, { error: 'Landing page not found' });
      const channel = db.channels.find((c) => c.id === page.channelId);
      const bot = db.bots.find((x) => x.id === (page.botId || (channel && channel.botId)));
      if (isBotUa(req.headers['user-agent']) || !bot || !channel || !channel.chatId)
        return sendJSON(res, 200, { preparedId: '', redirectUrl: '' });
      try {
        const requestMode = db.settings.joinMode === 'request';
        const invite = await tg(bot, 'createChatInviteLink', { chat_id: channel.chatId,
          name: 'prep_' + Date.now().toString(36),
          ...(requestMode ? { creates_join_request: true } : { member_limit: 1 }),
          expire_date: Math.floor(Date.now() / 1000) + 7 * 86400 });
        const prep = { id: uid('prep_'), pageId: page.id, inviteLink: invite.invite_link,
          eventId: uid('lead_'), ts: nowISO(), used: false };
        db.preparedInvites = (db.preparedInvites || []).filter((x) =>
          Date.now() - new Date(x.ts).getTime() < 86400 * 1000);
        db.preparedInvites.unshift(prep); db.preparedInvites = db.preparedInvites.slice(0, 5000); save();
        return sendJSON(res, 200, { preparedId: prep.id, redirectUrl: prep.inviteLink, eventId: prep.eventId });
      } catch (e) { return sendJSON(res, 200, { preparedId: '', redirectUrl: '' }); }
    }
    if (method === 'POST' && p === '/api/track/click') {
      if (rateLimited('click:' + clientIp(req), 60, 60000)) return sendJSON(res, 429, { error: 'Too many requests' });
      const b = await readBody(req);
      const page = db.pages.find((x) => x.slug === b.slug && x.active);
      if (!page) return sendJSON(res, 404, { error: 'Landing page not found' });
      const channel = db.channels.find((c) => c.id === page.channelId);
      const bot = db.bots.find((x) => x.id === (page.botId || (channel && channel.botId)));
      let visitor = db.visitors.find((v) => v.id === b.visitorId);
      if (!visitor) { // click without a recorded visit (consent pending / direct) — still record honestly
        visitor = { id: uid('vis_'), visitorKey: cookies(req).mt_vid || uid('vid_'), pageId: page.id, ts: nowISO(),
          utm: b.utm || {}, fbclid: b.fbclid || '', fbp: '', fbc: b.fbclid ? `fb.1.${Date.now()}.${b.fbclid}` : '',
          ip: clientIp(req), ipHash: sha256(clientIp(req)), ua: String(req.headers['user-agent'] || '').slice(0, 300),
          referrer: '', consent: false, eventId: uid('pv_'), implicit: true };
        db.visitors.unshift(visitor);
      }
      const ua = String(req.headers['user-agent'] || '');
      const botClick = isBotUa(ua);
      /* Duplicate-click guard: same visitor re-clicking within 60s reuses the first
         click/invite and does NOT fire a second Lead event. */
      const recentClick = db.clicks.find((c) => c.visitorId === visitor.id && c.pageId === page.id && !c.invalid &&
        Date.now() - new Date(c.ts).getTime() < 60000);
      if (recentClick && !botClick) {
        const dupUrl = recentClick.inviteLink || (channel && channel.inviteLink) ||
          (channel && channel.username ? 'https://t.me/' + channel.username.replace('@', '') : page.fallbackUrl || 'https://telegram.org');
        return sendJSON(res, 200, { clickId: recentClick.id, eventId: recentClick.eventId,
          pixelEvent: db.meta.eventMap.click || 'Lead', redirectUrl: dupUrl, duplicate: true });
      }
      const prep = b.preparedId ? (db.preparedInvites || []).find((x) => x.id === b.preparedId && !x.used && x.pageId === page.id) : null;
      if (prep) prep.used = true;
      const eventId = prep ? prep.eventId : uid('lead_');
      const click = { id: uid('clk_'), visitorId: visitor.id, pageId: page.id, ts: nowISO(),
        utm: visitor.utm || b.utm || {}, inviteLink: '', inviteError: '', eventId,
        invalid: botClick ? 'bot_user_agent' : '' };
      let redirectUrl = '';
      /* Exact attribution: one-time invite link unique to this click.
         Telegram returns this invite_link in the chat_member update when the user joins. */
      if (prep && !botClick) { click.inviteLink = prep.inviteLink; redirectUrl = prep.inviteLink; }
      else if (bot && channel && channel.chatId && !botClick) {
        try {
          const requestMode = db.settings.joinMode === 'request';
          const invite = await tg(bot, 'createChatInviteLink', { chat_id: channel.chatId,
            name: click.id.slice(0, 32),
            ...(requestMode ? { creates_join_request: true } : { member_limit: 1 }),
            expire_date: Math.floor(Date.now() / 1000) + 7 * 86400 });
          click.inviteLink = invite.invite_link; redirectUrl = invite.invite_link;
        } catch (e) { click.inviteError = String(e.message).slice(0, 300); log('error', 'invite_link_failed', click.inviteError); }
      }
      if (!redirectUrl) {
        redirectUrl = (channel && channel.inviteLink) ||
          (channel && channel.username ? 'https://t.me/' + channel.username.replace('@', '') : page.fallbackUrl || 'https://telegram.org');
        if (!click.inviteError) click.inviteError = 'Unique invite not created (bot/channel not fully configured); join will be unattributed';
      }
      db.clicks.unshift(click); save();
      broadcast('click', { message: `Telegram CTA click on ${page.name}`, status: 'click' });
      if (!botClick && visitor.consent) { const cp = sendCapiEvent({ eventName: db.meta.eventMap.click || 'Lead', eventId,
        sourceUrl: (PUBLIC_URL || '') + '/p/' + page.slug, visitor,
        customData: { content_name: page.name, channel: channel ? channel.name : '' } }).catch(() => {});
        if (IS_SERVERLESS) await cp; }
      return sendJSON(res, 200, { clickId: click.id, eventId, pixelEvent: db.meta.eventMap.click || 'Lead', redirectUrl });
    }
    /* Telegram webhook */
    if (method === 'POST' && p.startsWith('/api/telegram/webhook/')) {
      const bot = db.bots.find((x) => x.id === p.split('/').pop());
      if (!bot) return sendJSON(res, 404, { error: 'Unknown bot' });
      if (bot.webhookSecret && req.headers['x-telegram-bot-api-secret-token'] !== bot.webhookSecret)
        return sendJSON(res, 403, { error: 'Invalid webhook secret' });
      const update = await readBody(req);
      await processTelegramUpdate(bot, update);
      return sendJSON(res, 200, { ok: true });
    }


    if (method === 'GET' && p.startsWith('/media/')) {
      const item = (db.media || []).find((x) => x.id === p.slice(7));
      if (!item) { res.writeHead(404); return res.end('Not found'); }
      const buf = Buffer.from(item.data, 'base64');
      res.writeHead(200, { 'Content-Type': item.mime, 'Content-Length': buf.length,
        'Cache-Control': 'public, max-age=86400', 'X-Content-Type-Options': 'nosniff' });
      return res.end(buf);
    }
    if (method === 'GET' && p === '/api/facebook/callback') {
      const code = url.searchParams.get('code'); const state = url.searchParams.get('state');
      const fail = (msg) => { res.writeHead(302, { Location: '/?fb=error&msg=' + encodeURIComponent(msg) }); res.end(); };
      if (!code) return fail(url.searchParams.get('error_description') || 'Facebook login cancel aayiduchu machi');
      if (!db.meta.fbOAuthState || state !== db.meta.fbOAuthState) return fail('Security check fail aayiduchu machi, marubadiyum connect pannu');
      try {
        const redirect = (PUBLIC_URL || '') + '/api/facebook/callback';
        const tokUrl = `https://graph.facebook.com/${GRAPH_VERSION}/oauth/access_token?client_id=${encodeURIComponent(db.meta.appId)}` +
          `&client_secret=${encodeURIComponent(decrypt(db.meta.appSecretEnc))}&redirect_uri=${encodeURIComponent(redirect)}&code=${encodeURIComponent(code)}`;
        const tr = await fetch(tokUrl, { signal: AbortSignal.timeout(20000) });
        const td = await tr.json().catch(() => ({}));
        if (!td.access_token) throw new Error((td.error && td.error.message) || 'Token kedaikala machi');
        const me = await graphGet('me?fields=id,name', td.access_token);
        db.meta.fbUserTokenEnc = encrypt(td.access_token);
        db.meta.fbUserName = me.name || ''; db.meta.fbConnectedAt = nowISO(); db.meta.fbOAuthState = '';
        save(); log('info', 'facebook_connected', me.name || me.id);
        res.writeHead(302, { Location: '/?fb=connected' }); return res.end();
      } catch (e) { return fail(e.message); }
    }

    /* ---------- auth ---------- */
    if (p === '/api/auth/status') return sendJSON(res, 200, { setupNeeded: db.users.length === 0, user: publicUser(currentUser(req)),
      serverless: IS_SERVERLESS, storage: storageName });
    if (method === 'POST' && p === '/api/auth/setup') {
      if (db.users.length) return sendJSON(res, 400, { error: 'Admin already created. Please log in.' });
      const b = await readBody(req);
      if (!b.email || !b.password || String(b.password).length < 8) return sendJSON(res, 400, { error: 'Email and a password of 8+ characters are required' });
      const user = { id: uid('usr_'), name: String(b.name || 'Admin').slice(0, 80), email: String(b.email).toLowerCase().trim(),
        role: 'admin', passwordHash: hashPassword(b.password), createdAt: nowISO() };
      db.users.push(user); save(); log('info', 'admin_created', user.email);
      return loginResponse(req, res, user);
    }
    if (method === 'POST' && p === '/api/auth/login') {
      if (rateLimited('login:' + clientIp(req), 10, 60000)) return sendJSON(res, 429, { error: 'Too many login attempts. Wait a minute.' });
      const b = await readBody(req);
      const user = db.users.find((u) => u.email === String(b.email || '').toLowerCase().trim());
      if (!user || !verifyPassword(b.password || '', user.passwordHash)) return sendJSON(res, 401, { error: 'Invalid email or password' });
      log('info', 'login', user.email);
      return loginResponse(req, res, user);
    }
    if (method === 'POST' && p === '/api/auth/logout') {
      const token = cookies(req).mt_session;
      db.sessions = db.sessions.filter((s) => s.tokenHash !== sha256(token || '')); save();
      res.setHeader('Set-Cookie', sessionCookie(req, '', 0));
      return sendJSON(res, 200, { ok: true });
    }
    function loginResponse(req2, res2, user) {
      const token = crypto.randomBytes(32).toString('base64url');
      db.sessions = db.sessions.filter((s) => s.expiresAt > Date.now());
      db.sessions.push({ tokenHash: sha256(token), userId: user.id, expiresAt: Date.now() + 7 * 864e5 });
      save();
      res2.setHeader('Set-Cookie', sessionCookie(req2, token, 7 * 86400));
      return sendJSON(res2, 200, { user: publicUser(user) });
    }

    /* ---------- protected API ---------- */
    if (p.startsWith('/api/')) {
      const user = currentUser(req);
      if (!user) return sendJSON(res, 401, { error: 'Please log in' });
      if (method !== 'GET' && user.role !== 'admin') return sendJSON(res, 403, { error: 'Viewer role is read-only' });
      const q = url.searchParams;
      const r = dateRange(q);

      if (p === '/api/bootstrap') return sendJSON(res, 200, { user: publicUser(user), setup: setupStatus(),
        meta: publicMeta(), settings: db.settings, publicUrl: PUBLIC_URL, storage: storageName, serverless: IS_SERVERLESS,
        counts: { bots: db.bots.length, channels: db.channels.length, pages: db.pages.length } });
      if (p === '/api/dashboard') return sendJSON(res, 200, { metrics: metrics(r), setup: setupStatus(),
        series: dailySeries(14), live: liveFeed(20) });
      if (p === '/api/live') return sendJSON(res, 200, { live: liveFeed(50) });
      if (p === '/api/stream') {
        res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' });
        res.write(`event: ready\ndata: {"type":"ready"}\n\n`);
        sseClients.add(res);
        const ping = setInterval(() => { try { res.write(': ping\n\n'); } catch { clearInterval(ping); } }, 25000);
        req.on('close', () => { clearInterval(ping); sseClients.delete(res); });
        return;
      }
      if (p === '/api/campaigns') {
        const map = new Map();
        const keyOf = (utm) => (utm && (utm.utm_campaign || utm.campaign_id)) || '(no campaign)';
        for (const v of db.visitors.filter((x) => inRange(x.ts, r))) {
          const k = keyOf(v.utm); const row = map.get(k) || blankCampaign(k); row.landingViews++; map.set(k, row);
        }
        for (const c of db.clicks.filter((x) => inRange(x.ts, r))) {
          const k = keyOf(c.utm); const row = map.get(k) || blankCampaign(k); row.telegramClicks++; map.set(k, row);
        }
        for (const j of db.joins.filter((x) => inRange(x.ts, r) && x.status === 'verified' && x.clickId)) {
          const click = db.clicks.find((c) => c.id === j.clickId);
          const k = keyOf(click && click.utm); const row = map.get(k) || blankCampaign(k); row.verifiedJoins++; map.set(k, row);
        }
        for (const i of db.insights.filter((x) => inRange(x.dateStart || x.syncedAt, r))) {
          const k = i.campaignName || i.campaignId || '(meta)';
          const row = map.get(k) || blankCampaign(k);
          row.campaignId = i.campaignId; row.adsetName = i.adsetName; row.adId = i.adId;
          row.impressions += i.impressions || 0; row.reach += i.reach || 0; row.linkClicks += i.linkClicks || 0;
          row.spend = round2(row.spend + (i.spend || 0)); map.set(k, row);
        }
        const rows = [...map.values()].map((row) => ({ ...row,
          ctr: row.impressions ? round2((row.linkClicks / row.impressions) * 100) : 0,
          cpc: row.linkClicks ? round2(row.spend / row.linkClicks) : 0,
          cpm: row.impressions ? round2((row.spend / row.impressions) * 1000) : 0,
          costPerJoin: row.verifiedJoins ? round2(row.spend / row.verifiedJoins) : 0,
          conversionRate: row.landingViews ? round2((row.verifiedJoins / row.landingViews) * 100) : 0 }));
        return sendJSON(res, 200, { campaigns: rows, series: dailySeries(14), currency: db.settings.currency });
      }
      if (p === '/api/meta-vs-actual') {
        const m = metrics(r);
        const metaConversions = db.insights.filter((i) => inRange(i.dateStart || i.syncedAt, r))
          .reduce((s, i) => s + (i.conversions || 0), 0);
        return sendJSON(res, 200, { currency: db.settings.currency, insightsSyncedAt: db.meta.insightsSyncedAt,
          rows: [
            { label: 'Clicks', meta: m.metaClicks, actual: m.visitors, note: 'Meta link clicks vs recorded landing visitors' },
            { label: 'Conversions / Joins', meta: metaConversions, actual: m.verifiedJoins, note: 'Meta-reported conversions vs verified Telegram joins' },
            { label: 'Spend', meta: m.spend, actual: m.spend, money: true, note: 'Spend comes from Meta Marketing API sync' },
            { label: 'Cost Per Join', meta: metaConversions ? round2(m.spend / metaConversions) : 0, actual: m.costPerJoin, money: true, note: 'True CPJ uses verified joins only' }
          ],
          capi: { sent: m.capiSent, failed: m.capiFailed, total: m.capiEvents,
            matchQuality: m.capiEvents ? round2((m.capiSent / m.capiEvents) * 100) : 0 },
          discrepancies: [
            m.metaClicks && m.visitors < m.metaClicks ? `${m.metaClicks - m.visitors} Meta clicks never reached/recorded on the landing page (accidental clicks, slow load, ad-blockers).` : null,
            m.unattributedJoins ? `${m.unattributedJoins} verified joins could not be matched to a click (joined via public link / forwarded invite).` : null,
            m.capiFailed ? `${m.capiFailed} CAPI events failed — check CAPI Event Logs and retry.` : null,
            (() => { const leads = db.capiEvents.filter((e) => inRange(e.ts, r) && e.eventName === (db.meta.eventMap.click || 'Lead') && e.status === 'sent' && !e.test).length;
              return leads > m.verifiedJoins ? `${leads} click (Lead) events vs ${m.verifiedJoins} verified joins. If Ads Manager "Website leads" matches the Lead count, the ad set is optimising for clicks — set its conversion event to CompleteRegistration so Meta optimises for verified joins only.` : null; })(),
            !db.meta.insightsSyncedAt ? 'Meta spend not synced yet — connect Ad Account + Ads token and run Sync in Pixel & CAPI Settings.' : null
          ].filter(Boolean) });
      }
      if (p === '/api/journeys') {
        const limit = Math.min(Number(q.get('limit') || 50), 200);
        const journeys = db.visitors.slice(0, limit).map((v) => {
          const click = db.clicks.find((c) => c.visitorId === v.id);
          const join = click && db.joins.find((j) => j.clickId === click.id);
          const page = db.pages.find((x) => x.id === v.pageId);
          return { visitorId: v.id, visitorKey: v.visitorKey.slice(0, 14) + '…', ts: v.ts,
            page: page ? page.name : '', utm: v.utm, fbclid: v.fbclid ? 'yes' : '', consent: v.consent,
            clickTs: click ? click.ts : null, joinStatus: join ? join.status : (click ? 'clicked_not_joined' : 'visited_only'),
            joinTs: join ? join.ts : null,
            timeline: [
              { step: 'Ad click / arrival', ts: v.ts, done: true },
              { step: 'Landing page recorded', ts: v.ts, done: true },
              { step: 'Telegram CTA clicked', ts: click ? click.ts : null, done: !!click },
              { step: 'Redirected to Telegram', ts: click ? click.ts : null, done: !!click },
              { step: 'Bot detected join', ts: join ? join.ts : null, done: !!join },
              { step: 'Membership verified', ts: join && join.status === 'verified' ? join.ts : null, done: !!(join && join.status === 'verified') },
              { step: 'CAPI conversion sent', ts: join ? ((db.capiEvents.find((e) => e.eventId === 'join_' + join.id && e.status === 'sent') || {}).ts || null) : null,
                done: !!(join && db.capiEvents.some((e) => e.eventId === 'join_' + join.id && e.status === 'sent')) }
            ] };
        });
        return sendJSON(res, 200, { journeys });
      }
      /* CRUD: bots / channels / pages */
      const crud = p.match(/^\/api\/(bots|channels|pages)(?:\/([^/]+))?(?:\/(verify|webhook|poll|duplicate))?$/);
      if (crud) return handleCrud(req, res, crud, method);
      if (p === '/api/meta-settings' && method === 'GET') return sendJSON(res, 200, { meta: publicMeta() });
      if (p === '/api/meta-settings' && method === 'PUT') {
        const b = await readBody(req);
        db.meta.pixelId = String(b.pixelId || '').trim();
        db.meta.adAccountId = String(b.adAccountId || '').trim().replace(/^act_/, '');
        db.meta.businessId = String(b.businessId || '').trim();
        db.meta.testEventCode = String(b.testEventCode || '').trim();
        db.meta.testMode = !!b.testMode;
        if (b.eventMap) db.meta.eventMap = { pageView: b.eventMap.pageView || 'PageView', click: b.eventMap.click || 'Lead', join: b.eventMap.join || 'CompleteRegistration' };
        if (b.capiToken) db.meta.capiTokenEnc = encrypt(String(b.capiToken).trim());
        if (b.adsToken) db.meta.adsTokenEnc = encrypt(String(b.adsToken).trim());
        if (b.appId !== undefined) db.meta.appId = String(b.appId || '').trim();
        if (b.appSecret) db.meta.appSecretEnc = encrypt(String(b.appSecret).trim());
        if (b.domainVerifyCode !== undefined) db.meta.domainVerifyCode = String(b.domainVerifyCode || '').trim();
        if (b.clearCapiToken) db.meta.capiTokenEnc = '';
        if (b.clearAdsToken) db.meta.adsTokenEnc = '';
        save(); log('info', 'meta_settings_updated', `pixel=${db.meta.pixelId || 'none'}`);
        return sendJSON(res, 200, { meta: publicMeta(), setup: setupStatus() });
      }
      if (p === '/api/meta-settings/test' && method === 'POST') {
        /* Meta rejects CAPI events with empty user_data ("Invalid parameter"),
           so the test event carries the admin's hashed ID + IP/UA like a real event. */
        const record = await sendCapiEvent({ eventName: 'Lead', eventId: uid('test_'), sourceUrl: PUBLIC_URL || 'https://example.com', test: true,
          customData: { content_name: 'CAPI connection test' },
          userData: { client_ip_address: clientIp(req),
            client_user_agent: String(req.headers['user-agent'] || 'Mozilla/5.0').slice(0, 300),
            external_id: [sha256('admin:' + user.email)] } });
        return sendJSON(res, record.status === 'sent' ? 200 : 400,
          { status: record.status, message: record.response, meta: publicMeta() });
      }
      if (p === '/api/meta/sync-insights' && method === 'POST') {
        const b = await readBody(req).catch(() => ({}));
        const token = decrypt(db.meta.adsTokenEnc) || decrypt(db.meta.capiTokenEnc);
        if (!db.meta.adAccountId || !token) return sendJSON(res, 400, { error: 'Set Ad Account ID and an Ads access token (ads_read) first' });
        const preset = ['today', 'last_7d', 'last_30d', 'last_90d'].includes(b.datePreset) ? b.datePreset : 'last_30d';
        const fields = 'campaign_name,campaign_id,adset_name,adset_id,ad_name,ad_id,impressions,reach,inline_link_clicks,clicks,ctr,cpc,cpm,spend,actions';
        const apiUrl = `https://graph.facebook.com/${GRAPH_VERSION}/act_${encodeURIComponent(db.meta.adAccountId)}/insights?level=ad&fields=${fields}&date_preset=${preset}&limit=500&access_token=${encodeURIComponent(token)}`;
        const resp = await fetch(apiUrl, { signal: AbortSignal.timeout(20000) });
        const data = await resp.json().catch(() => ({}));
        if (!resp.ok || data.error) return sendJSON(res, 400, { error: (data.error && data.error.message) || 'Meta insights sync failed' });
        const rows = (data.data || []).map((i) => ({
          id: uid('ins_'), syncedAt: nowISO(), dateStart: i.date_start, dateStop: i.date_stop,
          campaignName: i.campaign_name || '', campaignId: i.campaign_id || '', adsetName: i.adset_name || '',
          adsetId: i.adset_id || '', adName: i.ad_name || '', adId: i.ad_id || '',
          impressions: Number(i.impressions || 0), reach: Number(i.reach || 0),
          linkClicks: Number(i.inline_link_clicks || i.clicks || 0), spend: Number(i.spend || 0),
          conversions: (i.actions || []).filter((a) => /lead|complete_registration|subscribe|contact/i.test(a.action_type))
            .reduce((s, a) => s + Number(a.value || 0), 0)
        }));
        db.insights = rows; db.meta.insightsSyncedAt = nowISO(); save();
        log('info', 'insights_synced', `${rows.length} ad rows (${preset})`);
        return sendJSON(res, 200, { synced: rows.length, insightsSyncedAt: db.meta.insightsSyncedAt });
      }

      /* ---- Smart diagnostics + Pixel verification ---- */
      if (p === '/api/diagnostics' && method === 'GET')
        return sendJSON(res, 200, runDiagnostics());
      if (p === '/api/meta/verify-pixel' && method === 'POST') {
        const token = decrypt(db.meta.capiTokenEnc) || decrypt(db.meta.adsTokenEnc) || decrypt(db.meta.fbUserTokenEnc);
        if (!db.meta.pixelId) return sendJSON(res, 400, { ok: false,
          explain: explainError('Pixel ID missing'), error: 'Pixel ID innum add pannala machi.' });
        if (!token) return sendJSON(res, 400, { ok: false,
          explain: explainError('access token invalid'), error: 'CAPI token innum add pannala machi.' });
        try {
          const px = await graphGet(`${encodeURIComponent(db.meta.pixelId)}?fields=id,name,last_fired_time,creation_time`, token);
          db.meta.capiStatus = 'connected'; db.meta.capiCheckedAt = nowISO();
          db.meta.capiMessage = `Pixel "${px.name || db.meta.pixelId}" verified with Meta`;
          save();
          return sendJSON(res, 200, { ok: true, pixel: { id: px.id, name: px.name || '',
            lastFiredTime: px.last_fired_time || null, creationTime: px.creation_time || null },
            message: `Pixel "${px.name || ''}" active-a irukku machi, Meta confirm panniduchu.` });
        } catch (e) {
          return sendJSON(res, 400, { ok: false, error: e.message, explain: explainError(e.message) });
        }
      }
      if (p === '/api/meta/verify-adaccount' && method === 'POST') {
        const token = decrypt(db.meta.adsTokenEnc) || decrypt(db.meta.fbUserTokenEnc) || decrypt(db.meta.capiTokenEnc);
        if (!db.meta.adAccountId || !token) return sendJSON(res, 400, { ok: false,
          error: 'Ad Account ID illa token illa machi.', explain: explainError('ads_read permission') });
        try {
          const acc = await graphGet(`act_${encodeURIComponent(db.meta.adAccountId)}?fields=id,name,account_status,currency,timezone_name`, token);
          return sendJSON(res, 200, { ok: true, account: acc,
            message: `Ad account "${acc.name}" connect aayirukku machi (${acc.currency}, ${acc.timezone_name}).` });
        } catch (e) { return sendJSON(res, 400, { ok: false, error: e.message, explain: explainError(e.message) }); }
      }
      /* ---- Facebook Login connect (Meta OAuth) ----
         Needs the user's own Meta App ID + Secret (developers.facebook.com).
         Redirect URI to whitelist in the app: {PUBLIC_URL}/api/facebook/callback */
      if (p === '/api/facebook/connect-url' && method === 'GET') {
        if (!db.meta.appId || !db.meta.appSecretEnc) return sendJSON(res, 400, { ok: false,
          error: 'Meta App ID + App Secret first panel-la podanum machi.',
          steps: ['developers.facebook.com → My Apps → Create App (Business type)',
                  'App Settings → Basic-la App ID + App Secret copy pannu',
                  'Panel → Facebook Connect section-la paste panni Save pannu',
                  `App-la Valid OAuth Redirect URI add pannu: ${(PUBLIC_URL || 'https://your-site')}/api/facebook/callback`] });
        const state = uid('fbstate_');
        db.meta.fbOAuthState = state; save();
        const redirect = (PUBLIC_URL || '') + '/api/facebook/callback';
        const url = `https://www.facebook.com/${GRAPH_VERSION}/dialog/oauth?client_id=${encodeURIComponent(db.meta.appId)}` +
          `&redirect_uri=${encodeURIComponent(redirect)}&state=${encodeURIComponent(state)}` +
          `&scope=${encodeURIComponent('ads_read,business_management')}`;
        return sendJSON(res, 200, { ok: true, url, redirectUri: redirect });
      }
      if (p === '/api/facebook/assets' && method === 'GET') {
        const token = decrypt(db.meta.fbUserTokenEnc);
        if (!token) return sendJSON(res, 400, { ok: false, error: 'Facebook innum connect pannala machi.' });
        try {
          const [me, accounts] = await Promise.all([
            graphGet('me?fields=id,name', token),
            graphGet('me/adaccounts?fields=id,name,account_status,currency&limit=50', token)]);
          const pixels = [];
          for (const a of (accounts.data || []).slice(0, 10)) {
            try { const px = await graphGet(`${a.id}/adspixels?fields=id,name,last_fired_time&limit=50`, token);
              for (const x of px.data || []) pixels.push({ ...x, adAccountId: a.id, adAccountName: a.name });
            } catch { /* account without pixel access — skip honestly */ }
          }
          return sendJSON(res, 200, { ok: true, me, adAccounts: accounts.data || [], pixels });
        } catch (e) { return sendJSON(res, 400, { ok: false, error: e.message, explain: explainError(e.message) }); }
      }
      if (p === '/api/facebook/disconnect' && method === 'POST') {
        db.meta.fbUserTokenEnc = ''; db.meta.fbUserName = ''; db.meta.fbConnectedAt = null; save();
        return sendJSON(res, 200, { ok: true, message: 'Facebook disconnect panniten machi.' });
      }
      /* ---- Audiences (read from Marketing API when ads token exists) ---- */
      if (p === '/api/audiences' && method === 'GET') {
        const token = decrypt(db.meta.adsTokenEnc) || decrypt(db.meta.fbUserTokenEnc);
        if (!db.meta.adAccountId || !token) return sendJSON(res, 200, { ok: false, audiences: [],
          error: 'Audience list paakka ads_read token thevai machi.',
          explain: explainError('ads_read permission not granted') });
        try {
          const data = await graphGet(`act_${encodeURIComponent(db.meta.adAccountId)}/customaudiences?fields=id,name,subtype,approximate_count_lower_bound,approximate_count_upper_bound,delivery_status&limit=100`, token);
          return sendJSON(res, 200, { ok: true, audiences: data.data || [] });
        } catch (e) { return sendJSON(res, 200, { ok: false, audiences: [], error: e.message, explain: explainError(e.message) }); }
      }
      /* ---- Media library (images/videos stored in DB, served at /media/:id) ---- */
      if (p === '/api/media' && method === 'GET')
        return sendJSON(res, 200, { media: (db.media || []).map(({ data, ...m }) => m) });
      if (p === '/api/media' && method === 'POST') {
        const b = await readBody(req, 4 * 1024 * 1024);
        const m = /^data:([\w/+.-]+);base64,(.+)$/.exec(String(b.dataUrl || ''));
        if (!m) return sendJSON(res, 400, { error: 'File read panna mudiyala machi. Image illa video select pannu.' });
        const mime = m[1];
        if (!/^(image|video)\//.test(mime)) return sendJSON(res, 400, { error: 'Image / video file mattum dhaan upload panna mudiyum machi.' });
        const bytes = Math.floor(m[2].length * 3 / 4);
        if (bytes > 2.5 * 1024 * 1024) return sendJSON(res, 400,
          { error: 'File romba perusu machi (max 2.5 MB). Compress panni marubadiyum upload pannu.' });
        const item = { id: uid('med_'), name: String(b.name || 'media').slice(0, 120), mime,
          size: bytes, ts: nowISO(), data: m[2] };
        db.media = db.media || []; db.media.unshift(item); db.media = db.media.slice(0, 100); save();
        log('info', 'media_uploaded', `${item.name} (${Math.round(bytes / 1024)} KB)`);
        const { data, ...pub } = item;
        return sendJSON(res, 200, { media: pub, url: (PUBLIC_URL || '') + '/media/' + item.id });
      }
      if (p.startsWith('/api/media/') && method === 'DELETE') {
        db.media = (db.media || []).filter((x) => x.id !== p.split('/').pop()); save();
        return sendJSON(res, 200, { ok: true });
      }
      if (p === '/api/url-builder' && method === 'GET') return sendJSON(res, 200, { history: db.urlHistory.slice(0, 50), pages: db.pages });
      if (p === '/api/url-builder' && method === 'POST') {
        const b = await readBody(req);
        const page = db.pages.find((x) => x.id === b.pageId);
        if (!page) return sendJSON(res, 400, { error: 'Select a landing page' });
        const base = (PUBLIC_URL || `http://localhost:${PORT}`) + '/p/' + page.slug;
        const params = new URLSearchParams();
        const put = (k, v) => { if (v) params.set(k, String(v).trim()); };
        put('utm_source', b.source || 'facebook'); put('utm_medium', b.medium || 'cpc');
        put('utm_campaign', b.campaignName); put('utm_content', b.content); put('utm_term', b.term);
        put('campaign_id', b.campaignId); put('adset_id', b.adsetId); put('ad_id', b.adId);
        for (const [k, v] of Object.entries(b.custom || {})) put(k, v);
        const entry = { id: uid('url_'), ts: nowISO(), pageId: page.id, pageName: page.name,
          campaignName: b.campaignName || '', url: base + '?' + params.toString() };
        db.urlHistory.unshift(entry); db.urlHistory = db.urlHistory.slice(0, 200); save();
        return sendJSON(res, 200, { entry });
      }
      if (p.startsWith('/api/url-builder/') && method === 'DELETE') {
        db.urlHistory = db.urlHistory.filter((x) => x.id !== p.split('/').pop()); save();
        return sendJSON(res, 200, { ok: true });
      }
      if (p === '/api/capi-logs') return sendJSON(res, 200, { logs: db.capiEvents.slice(0, 200), meta: publicMeta() });
      if (p.match(/^\/api\/capi-logs\/[^/]+\/retry$/) && method === 'POST') {
        const record = db.capiEvents.find((e) => e.id === p.split('/')[3]);
        if (!record) return sendJSON(res, 404, { error: 'Event not found' });
        record.retries++; await deliverCapi(record);
        return sendJSON(res, 200, { record });
      }
      if (p === '/api/reports') {
        const type = q.get('type') || 'summary'; const format = q.get('format') || 'json';
        const m = metrics(r);
        let rows;
        if (type === 'daily' || type === 'weekly' || type === 'monthly') {
          const days = dailySeries(type === 'daily' ? 30 : type === 'weekly' ? 84 : 365);
          if (type === 'daily') rows = [['Date', 'Visitors', 'Telegram Clicks', 'Verified Joins', 'Leaves'],
            ...days.map((d) => [d.date, d.visitors, d.clicks, d.joins, d.leaves])];
          else {
            const buckets = new Map();
            for (const d of days) {
              const date = new Date(d.date + 'T00:00:00');
              let key;
              if (type === 'monthly') key = d.date.slice(0, 7);
              else { const monday = new Date(date); monday.setDate(date.getDate() - ((date.getDay() + 6) % 7));
                key = 'Week of ' + monday.toISOString().slice(0, 10); }
              const b = buckets.get(key) || { visitors: 0, clicks: 0, joins: 0, leaves: 0 };
              b.visitors += d.visitors; b.clicks += d.clicks; b.joins += d.joins; b.leaves += d.leaves;
              buckets.set(key, b);
            }
            rows = [[type === 'weekly' ? 'Week' : 'Month', 'Visitors', 'Telegram Clicks', 'Verified Joins', 'Leaves', 'Join CVR %'],
              ...[...buckets.entries()].map(([k, b]) => [k, b.visitors, b.clicks, b.joins, b.leaves,
                b.clicks ? round2((b.joins / b.clicks) * 100) : 0])];
          }
        }
        else if (type === 'joins') rows = [['Time', 'Channel', 'Username', 'Status', 'Attribution'],
          ...db.joins.filter((j) => inRange(j.ts, r)).map((j) => [j.ts, (db.channels.find((c) => c.id === j.channelId) || {}).name || j.chatId, j.username, j.status, j.attribution])];
        else if (type === 'capi') rows = [['Time', 'Event', 'Event ID', 'Status', 'Response'],
          ...db.capiEvents.filter((e) => inRange(e.ts, r)).map((e) => [e.ts, e.eventName, e.eventId, e.status, e.response])];
        else if (type === 'pages') rows = [['Page', 'Visitors', 'Clicks', 'Verified Joins', 'Join CVR %'],
          ...db.pages.map((pg) => { const v = db.visitors.filter((x) => x.pageId === pg.id && inRange(x.ts, r)).length;
            const c = db.clicks.filter((x) => x.pageId === pg.id && inRange(x.ts, r)).length;
            const j = db.joins.filter((x) => x.pageId === pg.id && x.status === 'verified' && inRange(x.ts, r)).length;
            return [pg.name, v, c, j, c ? round2((j / c) * 100) : 0]; })];
        else rows = [['Metric', 'Value'], ...Object.entries(m).map(([k, v]) => [k, v])];
        if (format === 'csv') {
          res.writeHead(200, { 'Content-Type': 'text/csv', 'Content-Disposition': `attachment; filename="report-${type}.csv"` });
          return res.end(toCSV(rows));
        }
        if (format === 'pdf') {
          const lines = rows.slice(0, 42).map((row) => row.join('   |   '));
          res.writeHead(200, { 'Content-Type': 'application/pdf', 'Content-Disposition': `attachment; filename="report-${type}.pdf"` });
          return res.end(simplePDF(`Attribution Report — ${type}`, lines));
        }
        return sendJSON(res, 200, { type, metrics: m, rows });
      }
      if (p === '/api/settings' && method === 'PUT') {
        const b = await readBody(req);
        if (b.currency) db.settings.currency = String(b.currency).slice(0, 8);
        if (b.revenuePerJoin !== undefined) db.settings.revenuePerJoin = Math.max(0, Number(b.revenuePerJoin) || 0);
        if (b.brandName) db.settings.brandName = String(b.brandName).slice(0, 80);
        if (b.joinMode) db.settings.joinMode = b.joinMode === 'request' ? 'request' : 'direct';
        save(); return sendJSON(res, 200, { settings: db.settings });
      }
      if (p === '/api/users' && method === 'GET') return sendJSON(res, 200, { users: db.users.map(publicUser) });
      if (p === '/api/users' && method === 'POST') {
        const b = await readBody(req);
        if (!b.email || !b.password || String(b.password).length < 8) return sendJSON(res, 400, { error: 'Email + 8+ character password required' });
        if (db.users.some((u) => u.email === String(b.email).toLowerCase().trim())) return sendJSON(res, 400, { error: 'User already exists' });
        const nu = { id: uid('usr_'), name: String(b.name || '').slice(0, 80), email: String(b.email).toLowerCase().trim(),
          role: b.role === 'admin' ? 'admin' : 'viewer', passwordHash: hashPassword(b.password), createdAt: nowISO() };
        db.users.push(nu); save(); log('info', 'user_created', nu.email);
        return sendJSON(res, 200, { user: publicUser(nu) });
      }
      if (p.startsWith('/api/users/') && method === 'DELETE') {
        const id = p.split('/').pop();
        if (id === user.id) return sendJSON(res, 400, { error: 'You cannot delete your own account' });
        db.users = db.users.filter((u) => u.id !== id); save();
        return sendJSON(res, 200, { ok: true });
      }
      if (p === '/api/join-requests' && method === 'GET') {
        return sendJSON(res, 200, { requests: db.joins.filter((j) => j.status === 'join_request').slice(0, 100)
          .map((j) => ({ id: j.id, ts: j.ts, username: j.username, chatId: j.chatId,
            channel: (db.channels.find((c) => c.id === j.channelId) || {}).name || j.chatId,
            attribution: j.attribution, canAct: !!j.telegramUserId })) });
      }
      const jrAction = p.match(/^\/api\/join-requests\/([^/]+)\/(approve|decline)$/);
      if (jrAction && method === 'POST') {
        const join = db.joins.find((j) => j.id === jrAction[1] && j.status === 'join_request');
        if (!join) return sendJSON(res, 404, { error: 'Join request not found' });
        if (!join.telegramUserId) return sendJSON(res, 400, { error: 'Telegram user ID not recorded for this request (older record)' });
        const bot = db.bots.find((x) => x.id === join.botId) || db.bots[0];
        if (!bot) return sendJSON(res, 400, { error: 'No bot connected' });
        try {
          await tg(bot, jrAction[2] === 'approve' ? 'approveChatJoinRequest' : 'declineChatJoinRequest',
            { chat_id: join.chatId, user_id: join.telegramUserId });
        } catch (e) { return sendJSON(res, 400, { error: e.message }); }
        join.status = jrAction[2] === 'approve' ? 'approved' : 'declined';
        save(); log('info', 'join_request_' + join.status, `chat=${join.chatId} user=@${join.username || ''}`);
        return sendJSON(res, 200, { ok: true, status: join.status,
          message: jrAction[2] === 'approve' ? 'Approved — the verified join will be recorded when Telegram confirms membership' : 'Declined' });
      }
      if (p === '/api/auth/change-password' && method === 'POST') {
        const b = await readBody(req);
        if (!verifyPassword(b.currentPassword || '', user.passwordHash))
          return sendJSON(res, 400, { error: 'Current password is incorrect' });
        if (!b.newPassword || String(b.newPassword).length < 8)
          return sendJSON(res, 400, { error: 'New password must be 8+ characters' });
        user.passwordHash = hashPassword(b.newPassword); save();
        log('info', 'password_changed', user.email);
        return sendJSON(res, 200, { ok: true, message: 'Password changed' });
      }
      if (p === '/api/logs') return sendJSON(res, 200, { logs: db.logs.slice(0, 200) });
      if (p === '/api/backup') {
        res.writeHead(200, { 'Content-Type': 'application/json', 'Content-Disposition': 'attachment; filename="attribution-backup.json"' });
        return res.end(JSON.stringify({ exportedAt: nowISO(), note: 'Tokens are AES-256-GCM encrypted; keep ENCRYPTION_KEY safe.', db }, null, 2));
      }
      if (p === '/api/reset' && method === 'POST') {
        const b = await readBody(req);
        if (b.confirm !== 'RESET' || !verifyPassword(b.password || '', user.passwordHash))
          return sendJSON(res, 400, { error: 'Type RESET and enter your admin password to confirm' });
        db.visitors = []; db.clicks = []; db.joins = []; db.leaves = []; db.capiEvents = []; db.insights = [];
        save(); log('warn', 'data_reset', user.email);
        return sendJSON(res, 200, { ok: true });
      }
      return sendJSON(res, 404, { error: 'API route not found' });
    }

    /* static dashboard */
    if (method === 'GET') {
      const file = p === '/' ? 'index.html' : p.slice(1);
      const full = path.normalize(path.join(PUBLIC_DIR, file));
      if (full.startsWith(PUBLIC_DIR) && fs.existsSync(full) && fs.statSync(full).isFile()) {
        res.writeHead(200, { 'Content-Type': MIME[path.extname(full)] || 'application/octet-stream',
          'X-Content-Type-Options': 'nosniff', 'Cache-Control': 'no-cache' });
        return res.end(fs.readFileSync(full));
      }
      res.writeHead(200, { 'Content-Type': 'text/html' });
      return res.end(fs.readFileSync(path.join(PUBLIC_DIR, 'index.html')));
    }
    return sendJSON(res, 404, { error: 'Not found' });
  } catch (e) {
    console.error(e);
    log('error', 'server_error', e.message);
    if (!res.headersSent) return sendJSON(res, 500, { error: e.message || 'Server error' });
  }
}
function blankCampaign(name) {
  return { campaign: name, campaignId: '', adsetName: '', adId: '', impressions: 0, reach: 0, linkClicks: 0,
    spend: 0, landingViews: 0, telegramClicks: 0, verifiedJoins: 0 };
}
function liveFeed(limit) {
  const items = [
    ...db.visitors.slice(0, limit).map((v) => ({ ts: v.ts, type: 'visitor', status: 'visitor',
      message: `Visitor on ${(db.pages.find((x) => x.id === v.pageId) || {}).name || 'landing page'}${v.utm && v.utm.utm_campaign ? ' · ' + v.utm.utm_campaign : ''}` })),
    ...db.clicks.slice(0, limit).map((c) => ({ ts: c.ts, type: 'click', status: 'click', message: 'Telegram CTA click' })),
    ...db.joins.slice(0, limit).map((j) => ({ ts: j.ts, type: 'join', status: j.status,
      message: j.status === 'verified' ? `Verified join (${j.attribution === 'exact_invite_link' ? 'attributed' : 'unattributed'})` : 'Join request' })),
    ...db.leaves.slice(0, limit).map((l) => ({ ts: l.ts, type: 'leave', status: 'leave', message: 'Channel leave' })),
    ...db.capiEvents.slice(0, limit).map((e) => ({ ts: e.ts, type: 'capi', status: e.status, message: `CAPI ${e.eventName} ${e.status}` }))
  ];
  return items.sort((a, b) => new Date(b.ts) - new Date(a.ts)).slice(0, limit);
}
async function handleCrud(req, res, match, method) {
  const [, kind, id, action] = match;
  const collection = db[kind];
  const pub = kind === 'bots' ? publicBot : kind === 'channels' ? publicChannel : (x) => x;
  if (method === 'GET' && !id) {
    const extra = kind === 'pages' ? { channels: db.channels.map(publicChannel), bots: db.bots.map(publicBot), publicUrl: PUBLIC_URL } : {};
    const items = collection.map((item) => kind === 'pages' ? { ...item,
      stats: { visitors: db.visitors.filter((v) => v.pageId === item.id).length,
        clicks: db.clicks.filter((c) => c.pageId === item.id).length,
        joins: db.joins.filter((j) => j.pageId === item.id && j.status === 'verified').length } } : pub(item));
    return sendJSON(res, 200, { items, ...extra });
  }
  const b = method === 'GET' ? {} : await readBody(req).catch(() => ({}));
  if (method === 'POST' && !id) {
    let item;
    if (kind === 'bots') {
      if (!b.token) return sendJSON(res, 400, { error: 'BotFather token is required' });
      item = { id: uid('bot_'), name: String(b.name || 'Telegram Bot').slice(0, 80), tokenEnc: encrypt(String(b.token).trim()),
        username: '', status: 'unverified', statusMessage: 'Not verified yet', webhookSecret: crypto.randomBytes(24).toString('base64url'),
        webhookSet: false, createdAt: nowISO() };
      db.bots.push(item); save();
      await verifyBot(item);
    } else if (kind === 'channels') {
      if (!b.chatId) return sendJSON(res, 400, { error: 'Channel Chat ID is required (e.g. -1001234567890)' });
      item = { id: uid('ch_'), name: String(b.name || 'Telegram Channel').slice(0, 80), chatId: normalizeChatId(b.chatId),
        username: String(b.username || '').trim(), inviteLink: String(b.inviteLink || '').trim(), botId: b.botId || '',
        status: 'unverified', statusMessage: 'Not verified yet', memberCount: null, createdAt: nowISO() };
      db.channels.push(item); save();
      await verifyChannel(item);
    } else {
      if (!b.name) return sendJSON(res, 400, { error: 'Landing page name is required' });
      let slug = slugify(b.slug || b.name);
      if (db.pages.some((x) => x.slug === slug)) slug = slug + '-' + crypto.randomBytes(2).toString('hex');
      item = { id: uid('pg_'), name: String(b.name).slice(0, 100), slug, channelId: b.channelId || '', botId: b.botId || '',
        headline: String(b.headline || b.name).slice(0, 160), description: String(b.description || '').slice(0, 1000),
        ctaText: String(b.ctaText || 'Join Telegram Channel').slice(0, 80), badge: String(b.badge || '').slice(0, 60),
        logoUrl: String(b.logoUrl || '').slice(0, 500), accent: String(b.accent || '#0a84ff'), footerText: String(b.footerText || '').slice(0, 120),
        fallbackUrl: String(b.fallbackUrl || '').slice(0, 500), active: b.active !== false, createdAt: nowISO() };
      db.pages.push(item); save();
    }
    log('info', kind + '_created', item.name);
    return sendJSON(res, 200, { item: pub(item), setup: setupStatus() });
  }
  const item = collection.find((x) => x.id === id);
  if (!item) return sendJSON(res, 404, { error: 'Not found' });
  if (method === 'PUT') {
    if (kind === 'bots') { if (b.name) item.name = String(b.name).slice(0, 80); if (b.token) { item.tokenEnc = encrypt(String(b.token).trim()); await verifyBot(item); } }
    if (kind === 'channels') { for (const k of ['name', 'chatId', 'username', 'inviteLink', 'botId']) if (b[k] !== undefined) item[k] = String(b[k]).trim();
      item.chatId = normalizeChatId(item.chatId); }
    if (kind === 'pages') {
      for (const k of ['name', 'channelId', 'botId', 'headline', 'description', 'ctaText', 'badge', 'logoUrl', 'accent', 'footerText', 'fallbackUrl'])
        if (b[k] !== undefined) item[k] = String(b[k]);
      if (b.slug) { const s = slugify(b.slug); if (!db.pages.some((x) => x.slug === s && x.id !== item.id)) item.slug = s; }
      if (b.active !== undefined) item.active = !!b.active;
    }
    save(); return sendJSON(res, 200, { item: pub(item), setup: setupStatus() });
  }
  if (method === 'DELETE') {
    db[kind] = collection.filter((x) => x.id !== id); save();
    if (kind === 'bots') pollingBots.delete(id);
    log('warn', kind + '_deleted', item.name);
    return sendJSON(res, 200, { ok: true, setup: setupStatus() });
  }
  if (method === 'POST' && action === 'verify') {
    if (kind === 'bots') await verifyBot(item);
    if (kind === 'channels') await verifyChannel(item);
    return sendJSON(res, 200, { item: pub(item), setup: setupStatus() });
  }
  if (method === 'POST' && action === 'webhook' && kind === 'bots') {
    if (!PUBLIC_URL || !PUBLIC_URL.startsWith('https://'))
      return sendJSON(res, 400, { error: 'Set PUBLIC_URL to your public HTTPS domain first (Telegram webhooks require HTTPS), or use polling.' });
    try {
      await tg(item, 'setWebhook', { url: `${PUBLIC_URL}/api/telegram/webhook/${item.id}`,
        secret_token: item.webhookSecret, allowed_updates: ['chat_member', 'chat_join_request', 'my_chat_member'] });
      item.webhookSet = true; item.statusMessage = 'Webhook active'; save();
      return sendJSON(res, 200, { item: publicBot(item), message: 'Webhook set successfully' });
    } catch (e) { return sendJSON(res, 400, { error: e.message }); }
  }
  if (method === 'POST' && action === 'poll' && kind === 'bots') {
    if (pollingBots.has(item.id)) { pollingBots.delete(item.id); return sendJSON(res, 200, { message: 'Polling stopped' }); }
    try { await tg(item, 'deleteWebhook', {}); } catch { /* ignore */ }
    item.webhookSet = false; save(); pollBot(item);
    return sendJSON(res, 200, { message: 'Polling started — bot will now detect joins/leaves without a webhook' });
  }
  if (method === 'POST' && action === 'duplicate' && kind === 'pages') {
    const copy = { ...item, id: uid('pg_'), name: item.name + ' (Copy)', slug: item.slug + '-copy-' + crypto.randomBytes(2).toString('hex'), createdAt: nowISO() };
    db.pages.push(copy); save();
    return sendJSON(res, 200, { item: copy });
  }
  return sendJSON(res, 404, { error: 'Action not found' });
}
async function verifyBot(bot) {
  try {
    const me = await tg(bot, 'getMe');
    bot.username = '@' + me.username; bot.status = 'connected';
    bot.statusMessage = `Connected as @${me.username}`; bot.lastCheckedAt = nowISO();
    try {
      const wh = await tg(bot, 'getWebhookInfo');
      bot.webhookSet = !!wh.url; bot.webhookUrl = wh.url || '';
      bot.pendingUpdates = wh.pending_update_count ?? 0;
      bot.webhookError = wh.last_error_message || '';
      if (!wh.url) bot.statusMessage += ' · Webhook not set yet — click Set Webhook to detect joins';
      else if (wh.last_error_message) bot.statusMessage += ` · Webhook error: ${wh.last_error_message}`;
    } catch { /* webhook info is best-effort */ }
  } catch (e) {
    bot.status = 'error'; bot.statusMessage = String(e.message).slice(0, 300); bot.lastCheckedAt = nowISO();
  }
  save(); return bot;
}
async function verifyChannel(channel) {
  const bot = db.bots.find((x) => x.id === channel.botId) || db.bots[0];
  if (!bot) { channel.status = 'error'; channel.statusMessage = 'Connect a bot first, then verify the channel'; save(); return channel; }
  channel.botId = bot.id;
  channel.chatId = normalizeChatId(channel.chatId);
  try {
    let chat;
    try { chat = await tg(bot, 'getChat', { chat_id: channel.chatId }); }
    catch (firstErr) {
      /* Try the public @username form before giving up */
      const uname = (channel.username || '').trim();
      if (uname && uname !== channel.chatId) {
        chat = await tg(bot, 'getChat', { chat_id: uname.startsWith('@') ? uname : '@' + uname });
        channel.chatId = String(chat.id);
      } else throw firstErr;
    }
    if (chat.username) channel.username = '@' + chat.username;
    if (chat.title && (!channel.name || channel.name === 'Telegram Channel')) channel.name = chat.title;
    const me = await tg(bot, 'getMe');
    const member = await tg(bot, 'getChatMember', { chat_id: channel.chatId, user_id: me.id });
    try { channel.memberCount = await tg(bot, 'getChatMemberCount', { chat_id: channel.chatId }); } catch { /* optional */ }
    if (member.status === 'administrator' || member.status === 'creator') {
      channel.status = 'linked'; channel.statusMessage = 'Bot is admin — join/leave tracking active';
    } else {
      channel.status = 'error'; channel.statusMessage = `Bot is "${member.status}" in this channel. Make the bot an Administrator to track joins.`;
    }
  } catch (e) {
    channel.status = 'error';
    channel.statusMessage = /chat not found/i.test(e.message)
      ? `Chat not found for ID ${channel.chatId}. Check: (1) ID starts with -100, (2) bot is added as Administrator in the channel, (3) channel username is correct.`
      : String(e.message).slice(0, 300);
  }
  channel.lastCheckedAt = nowISO(); save(); return channel;
}

/* Entry points:
   - `node server.js` (VPS / Vortexa / local): long-running HTTP server.
   - Vercel: api/index.js exports `handler` as a serverless function. */
async function handler(req, res) {
  if (useRemote && !req.url.startsWith('/api/stream')) {
    /* Hold the response until remote DB writes land, so the next request
       (possibly on another serverless instance) sees this state. */
    const origEnd = res.end.bind(res);
    let ended = false;
    res.end = (...args) => {
      if (ended) return res;
      ended = true;
      flushSave().then(() => origEnd(...args), () => origEnd(...args));
      return res;
    };
  }
  await handleRequest(req, res);
  await flushSave();
}
if (require.main === module) {
  http.createServer(handler).listen(PORT, HOST, async () => {
    await ensureDbLoaded();
    console.log(`Meta + Telegram Attribution Engine running on http://${HOST}:${PORT}`);
    console.log(`Storage: ${storageName}${storageName === 'file' ? ' (' + DB_FILE + ')' : ''}`);
    console.log(PUBLIC_URL ? `Public URL: ${PUBLIC_URL}` : 'PUBLIC_URL not set (needed for Telegram webhook + absolute landing URLs)');
    if (process.env.TELEGRAM_POLLING === 'true' && !IS_SERVERLESS) db.bots.forEach((b) => pollBot(b));
  });
}
module.exports = { handler, flushSave };
