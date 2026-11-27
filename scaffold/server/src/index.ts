import express, { type NextFunction, type Request, type Response } from 'express';
import { createServer } from 'node:http';
import { createHmac, timingSafeEqual, randomUUID, randomBytes } from 'node:crypto';
import { WebSocketServer, WebSocket } from 'ws';
import * as oidc from 'openid-client';
import { URL } from 'node:url';
import { config } from './config.js';
import { getDb, ensureIndexes } from './db.js';
import { getRedis } from './redis.js';

const app = express();
const server = createServer(app);
const wss = new WebSocketServer({ noServer: true });
const instanceId = randomUUID();
let ready = false;
let stopping = false;

const workspaces = new Set(['ws_acme', 'ws_globex']);
const apiKeys = config.pigeon.apiKeys;

function redisKey(prefix: string) { return `sb:${prefix}`; }
function isWorkspace(id: unknown): id is string {
  return typeof id === 'string' && workspaces.has(id);
}

async function ensureEvent(workspace: string, key: string, frame: Record<string, unknown>) {
  const db = await getDb();
  const events = db.collection('events');
  const existing = await events.findOne({ workspace, key });
  if (existing) return existing.frame;
  const counters = db.collection<any>('counters');
  const counter = await counters.findOneAndUpdate(
    { _id: workspace },
    { $inc: { seq: 1 } },
    { upsert: true, returnDocument: 'after' },
  );
  const seq = (counter as any)?.seq ?? 1;
  const fullFrame = { seq, ...frame };
  try {
    await events.insertOne({ workspace, seq, key, frame: fullFrame, createdAt: new Date() });
  } catch (error: any) {
    if (error?.code === 11000) {
      const duplicate = await events.findOne({ workspace, key });
      if (duplicate) return duplicate.frame;
    }
    throw error;
  }
  await getRedis().publish(redisKey('events'), JSON.stringify({ workspace, frame: fullFrame }));
  return fullFrame;
}

async function upsertConversation(workspace: string, contact: string, activity?: Date) {
  const db = await getDb();
  await db.collection('conversations').updateOne(
    { workspace, contact },
    {
      $set: { lastActivityAt: activity ?? new Date() },
      $setOnInsert: { workspace, contact, assignee: null, state: 'open', createdAt: new Date() },
    },
    { upsert: true },
  );
  await db.collection('conversations').updateOne(
    { workspace, contact, state: 'closed' },
    { $set: { state: 'open' } },
  );
}

async function enqueueReply(workspace: string, contact: string, text: string, clientRef: string) {
  if (!isWorkspace(workspace)) throw Object.assign(new Error('unknown workspace'), { status: 404 });
  const db = await getDb();
  const now = new Date();
  try {
    await db.collection('outbound').insertOne({
      workspace, contact, text, client_ref: clientRef, status: 'queued', rank: 0,
      pigeon_id: null, attempts: 0, nextAttemptAt: now, lockedUntil: null, lockOwner: null,
      done: false, createdAt: now, sentBy: null,
    });
  } catch (error: any) {
    if (error?.code !== 11000) throw error;
  }
  await upsertConversation(workspace, contact, now);
  await ensureEvent(workspace, `outbound:${clientRef}`, {
    type: 'message.outbound', contact, client_ref: clientRef, status: 'queued',
  });
}

async function claimConversation(workspace: string, contact: string, agent: string) {
  const db = await getDb();
  try {
    const result = await db.collection('conversations').updateOne(
      { workspace, contact, assignee: { $in: [null, agent] } },
      {
        $set: { assignee: agent, lastActivityAt: new Date() },
        $setOnInsert: { workspace, contact, state: 'open', createdAt: new Date() },
      },
      { upsert: true },
    );
    if ((result as any).modifiedCount > 0 || (result as any).upsertedCount > 0) {
      await ensureEvent(workspace, `assigned:${workspace}:${contact}:${agent}:${randomUUID()}`, {
        type: 'conversation.assigned', contact, assignee: agent,
      });
    }
    return true;
  } catch (error: any) {
    if (error?.code === 11000) return false;
    const existing = await db.collection('conversations').findOne({ workspace, contact });
    if (existing?.assignee === agent) return true;
    return false;
  }
}

app.get('/healthz', (_req, res) => {
  if (!ready) return res.status(503).json({ ok: false });
  res.json({ ok: true });
});

app.post('/__grader/reset', express.json(), async (req, res) => {
  if (req.headers['x-grader-token'] !== config.graderToken) return res.status(401).json({ error: 'unauthorized' });
  try {
    const db = await getDb();
    await Promise.all(['messages', 'conversations', 'outbound', 'events', 'counters', 'webhook_events'].map((name) => db.collection(name).deleteMany({})));
    const redis = getRedis();
    let cursor = '0';
    do {
      const [next, keys] = await redis.scan(cursor, 'MATCH', 'sb:*', 'COUNT', 200);
      cursor = next;
      const removable = keys.filter((key) => !key.startsWith('sb:sess:') && !key.startsWith('sb:login:'));
      if (removable.length) await redis.del(...removable);
    } while (cursor !== '0');
    res.status(200).json({ ok: true });
  } catch {
    res.status(500).json({ error: 'reset failed' });
  }
});

app.get('/__grader/snapshot', async (req, res) => {
  if (req.headers['x-grader-token'] !== config.graderToken) return res.status(401).json({ error: 'unauthorized' });
  try {
    const db = await getDb();
    const workspacesSnapshot: Record<string, any> = {};
    for (const workspace of workspaces) {
      const messages = await db.collection('messages').find({ workspace }).sort({ occurred_at: 1, message_id: 1 }).toArray();
      const conversations = await db.collection('conversations').find({ workspace }).toArray();
      const outbound = await db.collection('outbound').find({ workspace }).toArray();
      const contacts: Record<string, any> = {};
      for (const conversation of conversations) {
        contacts[conversation.contact] = {
          inbound: messages.filter((message: any) => message.contact === conversation.contact).map((message: any) => message.message_id),
          assignee: conversation.assignee ?? null,
        };
      }
      for (const message of messages as any[]) {
        if (!contacts[message.contact]) contacts[message.contact] = { inbound: [], assignee: null };
        if (!contacts[message.contact].inbound.includes(message.message_id)) contacts[message.contact].inbound.push(message.message_id);
      }
      for (const message of outbound as any[]) {
        if (!contacts[message.contact]) contacts[message.contact] = { inbound: [], assignee: null };
      }
      workspacesSnapshot[workspace] = {
        contacts,
        outbound: Object.fromEntries((outbound as any[]).map((item) => [item.client_ref, item.status])),
      };
    }
    res.json({ workspaces: workspacesSnapshot });
  } catch {
    res.status(500).json({ error: 'snapshot failed' });
  }
});

app.post('/__grader/reply', express.json(), async (req, res) => {
  if (req.headers['x-grader-token'] !== config.graderToken) return res.status(401).json({ error: 'unauthorized' });
  const { workspace, contact, text, client_ref } = req.body ?? {};
  if (!isWorkspace(workspace) || typeof contact !== 'string' || typeof text !== 'string' || typeof client_ref !== 'string') {
    return res.status(400).json({ error: 'invalid reply' });
  }
  try {
    await enqueueReply(workspace, contact, text, client_ref);
    res.status(202).json({ ok: true });
  } catch (error: any) {
    res.status(error?.status ?? 500).json({ error: error?.message ?? 'reply failed' });
  }
});

app.post('/__grader/claim', express.json(), async (req, res) => {
  if (req.headers['x-grader-token'] !== config.graderToken) return res.status(401).json({ error: 'unauthorized' });
  const { workspace, contact, agent } = req.body ?? {};
  if (!isWorkspace(workspace) || typeof contact !== 'string' || typeof agent !== 'string') return res.status(400).json({ error: 'invalid claim' });
  const claimed = await claimConversation(workspace, contact, agent);
  res.status(claimed ? 200 : 409).json({ ok: claimed });
});

app.post('/webhooks/pigeon', express.raw({ type: '*/*', limit: '1mb' }), async (req, res) => {
  try {
    const raw = Buffer.isBuffer(req.body) ? req.body : Buffer.from('');
    const header = String(req.headers['x-pigeon-signature'] ?? '');
    const match = /^t=([0-9]+),v1=([0-9a-fA-F]+)$/.exec(header);
    if (!match) return res.status(401).end();
    const timestamp = Number(match[1]);
    const received = Buffer.from(match[2], 'hex');
    const expected = createHmac('sha256', config.pigeon.webhookSecret).update(`${match[1]}.${raw.toString('utf8')}`).digest();
    if (received.length !== expected.length || !timingSafeEqual(received, expected)) return res.status(401).end();
    if (Math.abs(Math.floor(Date.now() / 1000) - timestamp) > 300) return res.status(401).end();
    let body: any;
    try { body = JSON.parse(raw.toString('utf8')); } catch { return res.status(400).end(); }
    if (!isWorkspace(body.workspace)) return res.status(200).json({ ok: true });
    const db = await getDb();
    if (body.type === 'message.inbound') {
      const data = body.data;
      if (!data?.message_id || !data?.from || typeof data.text !== 'string') return res.status(400).end();
      const occurredAt = new Date(body.occurred_at ?? Date.now());
      await db.collection('messages').updateOne(
        { workspace: body.workspace, message_id: data.message_id },
        { $setOnInsert: { workspace: body.workspace, contact: data.from, message_id: data.message_id, text: data.text, occurred_at: occurredAt, receivedAt: new Date() } },
        { upsert: true },
      );
      await db.collection('conversations').updateOne(
        { workspace: body.workspace, contact: data.from },
        { $max: { lastActivityAt: occurredAt }, $set: { state: 'open' }, $setOnInsert: { assignee: null, createdAt: new Date() } },
        { upsert: true },
      );
      await ensureEvent(body.workspace, `inbound:${data.message_id}`, {
        type: 'message.inbound', contact: data.from, message_id: data.message_id,
      });
      return res.status(200).json({ ok: true });
    }
    if (body.type === 'message.status') {
      const data = body.data;
      if (!data?.client_ref || !data?.status) return res.status(200).json({ ok: true });
      const ranks: Record<string, number> = { queued: 0, accepted: 1, sent: 2, delivered: 3, failed: 3 };
      const rank = ranks[data.status];
      if (rank === undefined) return res.status(200).json({ ok: true });
      const outbound = await db.collection('outbound').findOne({ workspace: body.workspace, client_ref: data.client_ref });
      if (!outbound) return res.status(200).json({ ok: true });
      const update = await db.collection('outbound').updateOne(
        { workspace: body.workspace, client_ref: data.client_ref, rank: { $lt: rank } },
        { $set: { status: data.status, rank } },
      );
      if (update.modifiedCount > 0) {
        await ensureEvent(body.workspace, `status:${data.client_ref}:${data.status}`, {
          type: 'message.status', contact: outbound.contact, client_ref: data.client_ref, status: data.status,
        });
      }
      return res.status(200).json({ ok: true });
    }
    res.status(200).json({ ok: true });
  } catch {
    res.status(500).json({ error: 'processing failed' });
  }
});

function parseCookies(header?: string) {
  const result: Record<string, string> = {};
  for (const part of (header ?? '').split(';')) {
    const index = part.indexOf('=');
    if (index > 0) result[part.slice(0, index).trim()] = decodeURIComponent(part.slice(index + 1).trim());
  }
  return result;
}

async function getSession(req: Request) {
  const sid = parseCookies(req.headers.cookie).sid;
  if (!sid) return null;
  const value = await getRedis().get(redisKey(`sess:${sid}`));
  return value ? JSON.parse(value) : null;
}

async function requireMember(req: Request, res: Response, next: NextFunction) {
  const session = await getSession(req);
  if (!session) return res.status(401).json({ error: 'unauthorized' });
  (req as any).session = session;
  const workspace = String(req.query.workspace ?? req.params.workspace ?? '');
  if (!session.workspaces?.some((item: any) => item.id === workspace)) return res.status(403).json({ error: 'forbidden' });
  next();
}

let oidcConfig: oidc.Configuration | undefined;
async function getOidcConfig() {
  if (!oidcConfig) {
    oidcConfig = await oidc.discovery(
      new URL(config.oidc.issuer),
      config.oidc.clientId,
      config.oidc.clientSecret,
      undefined,
      { execute: [oidc.allowInsecureRequests] },
    );
  }
  return oidcConfig;
}

app.get('/auth/login', async (_req, res) => {
  try {
    const oidcConfig = await getOidcConfig();
    const state = oidc.randomState();
    const nonce = oidc.randomNonce();
    const codeVerifier = oidc.randomPKCECodeVerifier();
    const codeChallenge = await oidc.calculatePKCECodeChallenge(codeVerifier);
    await getRedis().set(redisKey(`login:${state}`), JSON.stringify({ nonce, codeVerifier }), 'EX', 600);
    const url = oidc.buildAuthorizationUrl(oidcConfig, {
      redirect_uri: config.oidc.redirectUri,
      scope: 'openid profile',
      state,
      nonce,
      code_challenge: codeChallenge,
      code_challenge_method: 'S256',
    });
    res.redirect(url.toString());
  } catch (error) {
    console.error('login unavailable', error);
    res.status(500).json({ error: 'login unavailable' });
  }
});

app.get('/auth/callback', async (req, res) => {
  try {
    const state = String(req.query.state ?? '');
    const redis = getRedis();
    const raw = await redis.get(redisKey(`login:${state}`));
    if (!raw) return res.status(400).send('invalid login state');
    await redis.del(redisKey(`login:${state}`));
    const login = JSON.parse(raw);
    const currentUrl = new URL(req.originalUrl, config.oidc.redirectUri);
    const oidcConfig = await getOidcConfig();
    const tokens = await oidc.authorizationCodeGrant(oidcConfig, currentUrl, {
      expectedState: state,
      expectedNonce: login.nonce,
      pkceCodeVerifier: login.codeVerifier,
    });
    const claims = tokens.claims();
    if (!claims) return res.status(401).send('no identity claims');
    const sub = String(claims.sub);
    const workspacesClaim = (claims as any).workspaces ?? [];
    const session = { sub, workspaces: workspacesClaim };
    const sid = randomBytes(32).toString('hex');
    await redis.set(redisKey(`sess:${sid}`), JSON.stringify(session), 'EX', 8 * 60 * 60);
    res.setHeader('Set-Cookie', `sid=${sid}; HttpOnly; SameSite=Lax; Path=/`);
    res.redirect(config.webOrigin);
  } catch {
    res.status(401).send('login failed');
  }
});

app.get('/api/me', async (req, res) => {
  const session = await getSession(req);
  if (!session) return res.status(401).json({ error: 'unauthorized' });
  res.json({ sub: session.sub, workspaces: session.workspaces });
});

app.get('/api/conversations', requireMember, async (req, res) => {
  const workspace = String(req.query.workspace);
  const limit = Math.min(100, Math.max(1, Number(req.query.limit ?? 30) || 30));
  const db = await getDb();
  const filter: any = { workspace };
  if (req.query.cursor) {
    const [time, id] = String(req.query.cursor).split('_');
    if (time && id) filter.$or = [
      { lastActivityAt: { $lt: new Date(time) } },
      { lastActivityAt: new Date(time), _id: { $lt: id } },
    ];
  }
  const items = await db.collection('conversations').find(filter).sort({ lastActivityAt: -1, _id: -1 }).limit(limit + 1).toArray();
  const hasMore = items.length > limit;
  const page = hasMore ? items.slice(0, limit) : items;
  const nextCursor = hasMore && page.length
    ? `${new Date(page[page.length - 1].lastActivityAt).toISOString()}_${page[page.length - 1]._id}`
    : null;
  res.json({ items: page, nextCursor });
});

app.get('/api/conversations/:contact/messages', requireMember, async (req, res) => {
  const workspace = String(req.query.workspace);
  const contact = req.params.contact;
  const db = await getDb();
  const inbound = await db.collection('messages').find({ workspace, contact }).sort({ occurred_at: 1, message_id: 1 }).toArray();
  const outbound = await db.collection('outbound').find({ workspace, contact }).sort({ createdAt: 1, client_ref: 1 }).toArray();
  const messages = [
    ...(inbound as any[]).map((item) => ({ id: item.message_id, direction: 'inbound', text: item.text, at: item.occurred_at })),
    ...(outbound as any[]).map((item) => ({ id: item.client_ref, direction: 'outbound', text: item.text, status: item.status, at: item.createdAt })),
  ].sort((a, b) => new Date(a.at).getTime() - new Date(b.at).getTime());
  res.json({ messages });
});

app.post('/api/conversations/:contact/reply', express.json(), requireMember, async (req, res) => {
  const workspace = String(req.query.workspace);
  const contact = req.params.contact;
  const text = req.body?.text;
  const clientRef = String(req.body?.client_ref ?? randomUUID());
  if (typeof text !== 'string') return res.status(400).json({ error: 'text required' });
  await enqueueReply(workspace, contact, text, clientRef);
  res.status(202).json({ client_ref: clientRef });
});

app.post('/api/conversations/:contact/claim', requireMember, async (req, res) => {
  const workspace = String(req.query.workspace);
  const session = (req as any).session;
  const claimed = await claimConversation(workspace, req.params.contact, session.sub);
  res.status(claimed ? 200 : 409).json({ ok: claimed });
});

app.post('/api/conversations/:contact/close', express.json(), requireMember, async (req, res) => {
  const workspace = String(req.query.workspace);
  const db = await getDb();
  await db.collection('conversations').updateOne({ workspace, contact: req.params.contact }, { $set: { state: 'closed' } });
  await ensureEvent(workspace, `updated:${req.params.contact}:${randomUUID()}`, { type: 'conversation.updated', contact: req.params.contact, state: 'closed' });
  res.json({ ok: true });
});

app.post('/api/conversations/:contact/reopen', express.json(), requireMember, async (req, res) => {
  const workspace = String(req.query.workspace);
  const db = await getDb();
  await db.collection('conversations').updateOne({ workspace, contact: req.params.contact }, { $set: { state: 'open' } });
  await ensureEvent(workspace, `updated:${req.params.contact}:${randomUUID()}`, { type: 'conversation.updated', contact: req.params.contact, state: 'open' });
  res.json({ ok: true });
});

const localSockets = new Map<string, Set<WebSocket>>();

server.on('upgrade', async (req, socket, head) => {
  try {
    const url = new URL(req.url ?? '/', 'http://localhost');
    if (url.pathname !== '/ws') return socket.destroy();
    const workspace = url.searchParams.get('workspace') ?? '';
    const session = await getSession(req as any);
    if (!session) {
      socket.write('HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n');
      return socket.destroy();
    }
    if (!session.workspaces?.some((item: any) => item.id === workspace)) {
      socket.write('HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n');
      return socket.destroy();
    }
    wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
  } catch {
    socket.destroy();
  }
});

wss.on('connection', async (ws: WebSocket, req: any) => {
  const url = new URL(req.url, 'http://localhost');
  const workspace = url.searchParams.get('workspace') ?? '';
  const afterText = url.searchParams.get('after');
  const after = afterText === null ? null : Number(afterText);
  if (!localSockets.has(workspace)) localSockets.set(workspace, new Set());
  localSockets.get(workspace)!.add(ws);
  let live = true;
  const buffer: any[] = [];
  let lastSent = 0;
  (ws as any)._replaying = true;
  (ws as any)._buffer = buffer;
  (ws as any)._lastSent = 0;
  ws.on('close', () => localSockets.get(workspace)?.delete(ws));
  ws.on('pong', () => { (ws as any)._alive = true; });
  (ws as any)._alive = true;

  if (after !== null && Number.isFinite(after)) {
    const db = await getDb();
    const missed = await db.collection('events').find({ workspace, seq: { $gt: after } }).sort({ seq: 1 }).toArray();
    for (const event of missed as any[]) {
      if (event.frame.seq > lastSent) {
        ws.send(JSON.stringify(event.frame));
        lastSent = event.frame.seq;
        (ws as any)._lastSent = lastSent;
      }
    }
  }
  for (const frame of buffer) {
    if (frame.seq > lastSent) {
      ws.send(JSON.stringify(frame));
      lastSent = frame.seq;
      (ws as any)._lastSent = lastSent;
    }
  }
  (ws as any)._replaying = false;
  buffer.length = 0;
  live = true;
  ws.send(JSON.stringify({ type: 'socket.ready', workspace }));
});

const redisSubscriber = getRedis().duplicate();
redisSubscriber.subscribe(redisKey('events'));
redisSubscriber.on('message', (_channel, payload) => {
  try {
    const message = JSON.parse(payload);
    const sockets = localSockets.get(message.workspace);
    if (!sockets) return;
    for (const ws of sockets) {
      if (ws.readyState !== WebSocket.OPEN) continue;
      if ((ws as any)._replaying) {
        (ws as any)._buffer.push(message.frame);
      } else if (message.frame.seq > ((ws as any)._lastSent ?? 0)) {
        ws.send(JSON.stringify(message.frame));
        (ws as any)._lastSent = message.frame.seq;
      }
    }
  } catch {}
});

setInterval(() => {
  wss.clients.forEach((ws: any) => {
    if (ws._alive === false) return ws.terminate();
    ws._alive = false;
    ws.ping();
  });
}, 25000);

async function takeLuaLease(workspace: string, now: Date) {
  const db = await getDb();
  return db.collection('outbound').findOneAndUpdate(
    {
      workspace,
      done: false,
      nextAttemptAt: { $lte: now },
      $or: [{ lockedUntil: null }, { lockedUntil: { $exists: false } }, { lockedUntil: { $lt: now } }],
    },
    { $set: { lockedUntil: new Date(now.getTime() + 20000), lockOwner: instanceId }, $inc: { attempts: 1 } },
    { sort: { nextAttemptAt: 1 }, returnDocument: 'after' },
  );
}

async function tokenBucket(workspace: string) {
  const redis = getRedis();
  const lua = `
local key=KEYS[1]
local capacity=tonumber(ARGV[1])
local refill=tonumber(ARGV[2])
local now=redis.call('TIME')
local nowms=tonumber(now[1])*1000+math.floor(tonumber(now[2])/1000)
local data=redis.call('HMGET',key,'tokens','time')
local tokens=tonumber(data[1]) or capacity
local time=tonumber(data[2]) or nowms
local elapsed=math.max(0,nowms-time)
tokens=math.min(capacity,tokens+(elapsed*refill/1000))
if tokens<1 then
 local wait=math.ceil((1-tokens)*1000/refill)
 redis.call('HMSET',key,'tokens',tokens,'time',nowms)
 redis.call('PEXPIRE',key,60000)
 return {0,wait}
end
tokens=tokens-1
redis.call('HMSET',key,'tokens',tokens,'time',nowms)
redis.call('PEXPIRE',key,60000)
return {1,0}
`;
  const result = await redis.eval(lua, 1, redisKey(`rl:${workspace}`), 8, 4) as [number, number];
  return { allowed: Number(result[0]) === 1, waitMs: Number(result[1]) };
}

async function outboxWorker() {
  if (stopping) return;
  try {
    const db = await getDb();
    const workspacesToScan = await db.collection('outbound').distinct('workspace', { done: false });
    for (const workspace of workspacesToScan as string[]) {
      if (!isWorkspace(workspace)) continue;
      const pause = await getRedis().get(redisKey(`pause:${workspace}`));
      const now = new Date();
      if (pause) continue;
      const job = await takeLuaLease(workspace, now);
      if (!job) continue;
      const bucket = await tokenBucket(workspace);
      if (!bucket.allowed) {
        await db.collection('outbound').updateOne({ _id: (job as any)._id }, {
          $set: { lockedUntil: null, nextAttemptAt: new Date(now.getTime() + bucket.waitMs) },
        });
        continue;
      }
      try {
        const response = await fetch(`${config.pigeon.url}/v1/messages`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            authorization: `Bearer ${apiKeys[workspace]}`,
            'Idempotency-Key': (job as any).client_ref,
          },
          body: JSON.stringify({ to: (job as any).contact, text: (job as any).text, client_ref: (job as any).client_ref }),
          signal: AbortSignal.timeout(6000),
        });
        if (response.status === 200) {
          const payload = await response.json().catch(() => ({} as any));
          await db.collection('outbound').updateOne(
            { _id: (job as any)._id, rank: { $lt: 1 } },
            { $set: { pigeon_id: payload.id ?? null, status: 'accepted', rank: 1, done: true, lockedUntil: null } },
          );
          await ensureEvent(workspace, `status:${(job as any).client_ref}:accepted`, {
            type: 'message.status', contact: (job as any).contact, client_ref: (job as any).client_ref, status: 'accepted',
          });
        } else if (response.status === 429) {
          const retry = Number(response.headers.get('retry-after') ?? '1');
          const waitMs = Math.max(1000, retry * 1000);
          await getRedis().set(redisKey(`pause:${workspace}`), '1', 'PX', waitMs);
          await db.collection('outbound').updateOne({ _id: (job as any)._id }, {
            $set: { nextAttemptAt: new Date(now.getTime() + waitMs), lockedUntil: null },
          });
        } else if (response.status >= 400 && response.status < 500) {
          await db.collection('outbound').updateOne({ _id: (job as any)._id }, {
            $set: { status: 'failed', rank: 3, done: true, lockedUntil: null },
          });
          await ensureEvent(workspace, `status:${(job as any).client_ref}:failed`, {
            type: 'message.status', contact: (job as any).contact, client_ref: (job as any).client_ref, status: 'failed',
          });
        } else {
          throw new Error(`pigeon status ${response.status}`);
        }
      } catch {
        const attempts = Number((job as any).attempts ?? 1);
        if (attempts >= 120) {
          await db.collection('outbound').updateOne({ _id: (job as any)._id }, {
            $set: { status: 'failed', rank: 3, done: true, lockedUntil: null },
          });
        } else {
          const delay = Math.min(5000, 500 * 2 ** Math.min(attempts - 1, 5)) + Math.floor(Math.random() * 250);
          await db.collection('outbound').updateOne({ _id: (job as any)._id }, {
            $set: { nextAttemptAt: new Date(now.getTime() + delay), lockedUntil: null },
          });
        }
      }
    }
  } catch {}
}

async function sweeper() {
  if (stopping) return;
  try {
    const db = await getDb();
    const messages = await db.collection('messages').find({}).limit(500).toArray();
    for (const message of messages as any[]) {
      const key = `inbound:${message.message_id}`;
      if (!await db.collection('events').findOne({ workspace: message.workspace, key })) {
        await ensureEvent(message.workspace, key, { type: 'message.inbound', contact: message.contact, message_id: message.message_id });
      }
    }
  } catch {}
}

async function boot() {
  await getDb();
  await getRedis().ping();
  await ensureIndexes();
  ready = true;
  server.listen(config.port, '0.0.0.0', () => console.log(`server on port ${config.port}`));
  setInterval(outboxWorker, 300);
  setInterval(sweeper, 3000);
  outboxWorker();
  sweeper();
}

for (const signal of ['SIGTERM', 'SIGINT']) {
  process.on(signal, () => {
    stopping = true;
    server.close(() => process.exit(0));
  });
}

boot().catch((error) => {
  console.error(error);
  process.exit(1);
});
