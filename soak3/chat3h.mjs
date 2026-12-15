import http from 'node:http';
import { DatabaseSync } from 'node:sqlite';
import { createHmac, timingSafeEqual } from 'node:crypto';
import { readFileSync } from 'node:fs';

// Loopback-only test service. Does not use the Sbooq DB, requests, credentials,
// domain, or repo. IPC control and fixture HMAC are not production auth.
const LIMIT = Number(process.env.FAN_FIXTURE_LIMIT ?? 100), RETAINED = Number(process.env.FAN_FIXTURE_KEEP ?? 50), MAX_JSON = 2300;
const BACKLOG = Number(process.env.FAN_FIXTURE_BACKLOG_BYTES ?? 32768);
const MAX_PAGES = Number(process.env.FAN_FIXTURE_MAX_PAGES ?? 512);
const secret = process.env.FAN_FIXTURE_SECRET;
if (!process.send || typeof secret !== 'string' || secret.length < 32 || !process.env.FAN_FIXTURE_DB) throw Error('Standalone local harness required');
const db = new DatabaseSync(process.env.FAN_FIXTURE_DB);
db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA wal_autocheckpoint=32; PRAGMA journal_size_limit=262144; PRAGMA max_page_count=${MAX_PAGES};
CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY, actor TEXT NOT NULL, retry TEXT NOT NULL, body TEXT NOT NULL, created INTEGER NOT NULL, UNIQUE(actor,retry));`);
const insert = db.prepare('INSERT INTO messages(actor,retry,body,created) VALUES(?,?,?,?) ON CONFLICT(actor,retry) DO NOTHING RETURNING id,body,created');
const byRetry = db.prepare('SELECT id,body,created FROM messages WHERE actor=? AND retry=?');
const newest = db.prepare('SELECT id,body,created FROM messages ORDER BY id DESC LIMIT ?');
const prune = db.prepare('DELETE FROM messages WHERE id <= (SELECT COALESCE(MAX(id),0) - ? FROM messages)');
let enabled = false, pendingWrites = 0;
const ui = readFileSync(new URL('./fixture.html',import.meta.url),'utf8');
const writerWindows=new Map();
const clients = new Map(), recentSends = [];
const stats = {accepted:0, overloaded:0, slowClosed:0, stalledDropped:0, published:0, failed:0, peak:0};
let lagMax = 0, lastTick = performance.now();
setInterval(() => { const now = performance.now(); const drift = now - lastTick - 1000; if (drift > lagMax) lagMax = drift; lastTick = now; }, 1000).unref();
const cutoff = (s) => Date.now() - s * 1000;
function identity(req) {
  const raw = req.headers.authorization;
  if (typeof raw !== 'string' || raw.length > 256) return null;
  const match = /^Bearer ([a-z][0-9]{3,7})\.(\d{10})\.([a-f0-9]{64})$/.exec(raw);
  if (!match) return null;
  const [, sub, exp, mac] = match;
  const expires = Number(exp) * 1000;
  if (expires <= Date.now() || expires > Date.now() + 600_000) return null;
  const want = createHmac('sha256',secret).update(`spectator-fixture:${sub}.${exp}`).digest();
  return timingSafeEqual(want,Buffer.from(mac,'hex')) ? {sub,expires} : null;
}
function json(res, code, data) {
  if (res.destroyed) return;
  res.writeHead(code, {'content-type':'application/json; charset=utf-8','cache-control':'no-store'});
  res.end(JSON.stringify(data));
}
function publicMessage(row) {return {id:row.id,body:row.body,created:row.created};}
function drop(sub, conn) {
  stats.slowClosed++;
  conn.res.destroy();
  if (clients.get(sub) === conn) clients.delete(sub);
}
// A reader that stops consuming must never grow the process without bound: the
// per-connection backlog is capped, and past the cap the reader is dropped and
// its client reconnects. The cap value is a config choice, not a measured limit.
function push(sub, conn, event, data) {
  if (conn.res.destroyed) return drop(sub, conn);
  const frame = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  if (conn.stalled) {
    // Test-only hook: models a transport that has stopped consuming, so the
    // backlog branch can be exercised deterministically without a real link.
    conn.backlog += frame.length;
    if (conn.backlog > BACKLOG) { stats.stalledDropped++; drop(sub, conn); }
    return;
  }
  if (!conn.res.write(frame)) {
    conn.backlog += frame.length;
    if (conn.backlog > BACKLOG) drop(sub, conn);
    return;
  }
  conn.backlog = 0;
}
function shutdown() {
  enabled = false;
  for (const conn of clients.values()) conn.res.end('event: disabled\ndata: {}\n\n');
  clients.clear();
}
async function payload(req) {
  let total = 0;
  const chunks = [];
  for await (const chunk of req) {
    total += chunk.length;
    if (total > MAX_JSON) throw Error('size');
    chunks.push(chunk);
  }
  return JSON.parse(Buffer.concat(chunks).toString('utf8'));
}
const server = http.createServer(async (req,res)=>{
  if (req.headers.host !== `127.0.0.1:${server.address().port}`) return json(res,403,{error:'fixture_only'});
  const path = new URL(req.url,'http://127.0.0.1').pathname;
  if (req.method==='GET' && path==='/') {
    res.writeHead(200, {'content-type':'text/html; charset=utf-8','cache-control':'no-store','content-security-policy':"default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'"});
    return res.end(ui);
  }
  if (!enabled) return json(res,503,{error:'chat_disabled'});
  const actor = identity(req);
  if (!actor) return json(res,401,{error:'invalid_session'});
  if (req.method === 'GET' && path === '/events') {
    if (clients.has(actor.sub)) return json(res,409,{error:'already_connected'});
    if (clients.size >= LIMIT) {stats.overloaded++; return json(res,429,{error:'chat_full'});}
    res.writeHead(200,{'content-type':'text/event-stream; charset=utf-8','cache-control':'no-store','connection':'keep-alive'});
    res.flushHeaders();
    const conn = {res,expires:actor.expires,backlog:0,stalled:req.headers['x-fixture-stall']==='1'};
    clients.set(actor.sub,conn);
    stats.accepted++; stats.peak = Math.max(stats.peak,clients.size);
    res.once('close',()=>{if(clients.get(actor.sub)===conn) clients.delete(actor.sub);});
    try {push(actor.sub,conn,'ready',newest.all(RETAINED).reverse().map(publicMessage));}
    catch {stats.failed++; shutdown();}
    return;
  }
  if (req.method === 'POST' && path === '/messages') {
    const conn = clients.get(actor.sub);
    if (!conn || conn.expires <= Date.now()) return json(res,403,{error:'not_admitted'});
    if (req.headers['content-type'] !== 'application/json') return json(res,415,{error:'json_required'});
    if (pendingWrites >= 16) {stats.overloaded++; return json(res,429,{error:'chat_busy'});}
    pendingWrites++;
    try {
      const input = await payload(req);
      if (!enabled || clients.get(actor.sub)!==conn || conn.expires <= Date.now()) return json(res,503,{error:'chat_disabled'});
      const body = typeof input?.body === 'string' ? input.body.trim() : '';
      const retry = input?.retry;
      if (typeof retry!=='string' || !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(retry) || !body || body.includes('\0') || Array.from(body).length>400 || /https?:|www\.|[0-9٠-٩]{8,}/i.test(body)) return json(res,400,{error:'invalid_text'});
      const existing = byRetry.get(actor.sub,retry);
      if (existing) return existing.body!==body ? json(res,409,{error:'retry_conflict'}) : json(res,200,publicMessage(existing));
      while (recentSends[0]<cutoff(1)) recentSends.shift();
      for (const [id,times] of writerWindows) if (times.at(-1)<cutoff(60)) writerWindows.delete(id);
      const recent = writerWindows.get(actor.sub) ?? [];
      while (recent[0]<cutoff(60)) recent.shift();
      if (recent.length>=6 || recentSends.length>=12 || (!writerWindows.has(actor.sub) && writerWindows.size>=256)) {stats.overloaded++;return json(res,429,{error:'rate_limited'});}
      const now = Date.now();
      recent.push(now); writerWindows.set(actor.sub,recent); recentSends.push(now);
      const saved = insert.get(actor.sub,retry,body,now);
      if (!saved) throw Error('save_failed');
      stats.published++;
      prune.run(RETAINED);
      const view=publicMessage(saved);
      for (const [sub,peer] of clients) {
        if (peer.expires <= Date.now()) {peer.res.end(); clients.delete(sub);}
        else push(sub,peer,'message',view);
      }
      return json(res,201,view);
    } catch(e) {
      if (e instanceof SyntaxError || e.message === 'size') return json(res,400,{error:'invalid_body'});
      stats.failed++; shutdown(); return json(res,503,{error:'chat_stopped'});
    } finally {pendingWrites--;}
  }
  return json(res,404,{error:'not_found'});
});
server.maxConnections=Number(process.env.FAN_FIXTURE_MAXCONN ?? 160);
server.requestTimeout=5000; server.headersTimeout=5000; server.keepAliveTimeout=1200;
const timer=setInterval(()=>{for(const [sub,conn] of clients) {
  if(conn.expires<=Date.now()) {conn.res.end();clients.delete(sub);}
  else if(!conn.res.write(': keepalive\n\n')) {stats.slowClosed++;conn.res.destroy();clients.delete(sub);}
}},15000).unref();
process.on('message',m=>{
  if(m==='enable') {enabled=true;process.send({enabled});}
  if(m==='disable') {shutdown();process.send({enabled});}
  if(m==='stats') { const snap={...stats,current:clients.size,pendingWrites,backlogBytes:[...clients.values()].reduce((n,c)=>n+c.backlog,0)}; const lag=lagMax; lagMax=0; process.send({stats:snap,backlogCap:BACKLOG,lagMs:Math.round(lag),currentRss:process.memoryUsage().rss,resources:process.resourceUsage()}); }
  if(m==='stop') {shutdown();clearInterval(timer);server.closeAllConnections();server.close(()=>{db.close();process.exit(0);});}
});
server.listen(0,'127.0.0.1',()=>process.send({port:server.address().port}));
