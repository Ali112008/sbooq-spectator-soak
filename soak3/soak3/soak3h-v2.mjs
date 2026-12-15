import { fork } from 'node:child_process';
import http from 'node:http';
import { createHmac, randomBytes, randomUUID } from 'node:crypto';
import { mkdir, writeFile, appendFile, stat, rm } from 'node:fs/promises';
import { once } from 'node:events';
import { setTimeout as sleep } from 'node:timers/promises';
import { join } from 'node:path';

// Multi-hour soak: 100 spectator streams held throughout, continuous posts,
// renewal waves, and a sample every 15 seconds of chat RSS, store size,
// event-loop lag and per-spectator delivery exactness. A five-minute summary is
// appended as it goes so a failure still leaves the trend readable. The chat
// keeps only the newest FAN_FIXTURE_KEEP messages (50), which is all a
// reconnecting spectator is ever replayed, so the store must stay bounded.
// Not the Sbooq application.

const arg = new Map();
for (let i = 2; i < process.argv.length; i += 2) arg.set(process.argv[i].replace(/^--/, ''), process.argv[i + 1]);
const minutes = Number(arg.get('minutes') ?? 180);
if (!Number.isFinite(minutes) || minutes < 1 || minutes > 330) throw Error('--minutes must be between 1 and 330');
const runSec = Math.round(minutes * 60);
const CLIENTS = 100, STALLED = 2, SAMPLE_MS = 15000, SUMMARY_MS = 300000;
const renewalEvery = 480000;
const OUT = 'soak3-results';
await mkdir(OUT, { recursive: true });
for (const stale of ['results.json', 'summary.md', 'timeline.ndjson', 'five-minute.md', 'aborted.json']) await rm(join(OUT, stale), { force: true });
const storePath = join(process.env.TMPDIR ?? '/tmp', 'spectator-soak3-store.db');
const secret = randomBytes(32).toString('hex');
const checks = [];
const check = (name, ok, detail) => { checks.push({ name, ok: Boolean(ok), detail }); console.log(`${ok ? 'PASS' : 'FAIL'} ${name} :: ${detail}`); };

const fan = fork(new URL('./chat3h.mjs', import.meta.url), [], { execArgv: ['--max-old-space-size=512'], env: { ...process.env, FAN_FIXTURE_SECRET: secret, FAN_FIXTURE_DB: storePath, FAN_FIXTURE_MAX_PAGES: '8192', FAN_FIXTURE_KEEP: '50', FAN_FIXTURE_LIMIT: '100' }, stdio: ['ignore', 'inherit', 'inherit', 'ipc'] });
const inbox = []; let waiter = null;
fan.on('message', m => { if (waiter) { const w = waiter; waiter = null; w(m); } else inbox.push(m); });
const nextMessage = () => inbox.length ? Promise.resolve(inbox.shift()) : new Promise(r => { waiter = r; });
const ask = async m => { fan.send(m); return nextMessage(); };

function request(port, path, { method = 'GET', auth, data } = {}) {
  return new Promise((resolve, reject) => {
    const headers = auth ? { authorization: auth } : {};
    if (data) headers['content-type'] = 'application/json';
    const req = http.request({ hostname: '127.0.0.1', port, path, method, headers, agent: false, timeout: 10000 }, res => {
      let text = ''; res.setEncoding('utf8'); res.on('data', x => text += x);
      res.on('end', () => resolve({ status: res.statusCode, body: text ? JSON.parse(text) : null }));
    });
    req.on('error', reject); req.on('timeout', () => req.destroy(Error('timeout')));
    req.end(data ? JSON.stringify(data) : undefined);
  });
}
const publishedIds = [];
const conns = [];
const current = new Map();
let port = 0;
const token = (i, ttl = 540) => { const sub = `s${String(i).padStart(3, '0')}`; const exp = Math.floor(Date.now() / 1000) + ttl; return { sub, auth: `Bearer ${sub}.${exp}.` + createHmac('sha256', secret).update(`spectator-fixture:${sub}.${exp}`).digest('hex') }; };
function connect(i, { paused = false, stalled = false } = {}) {
  const t = token(i);
  const attempt = (tries = 0) => new Promise((resolve, reject) => {
    const gate = setTimeout(() => { req.destroy(); reject(Error(`admission timeout ${i}`)); }, 10000);
    const req = http.get({ hostname: '127.0.0.1', port, path: '/events', agent: false, headers: { authorization: t.auth, ...(stalled ? { 'x-fixture-stall': '1' } : {}) } }, res => {
      clearTimeout(gate);
      if (res.statusCode !== 200) { res.resume(); if (res.statusCode === 409 && tries < 60) return sleep(200).then(() => attempt(tries + 1)).then(resolve, reject); resolve({ status: res.statusCode }); return; }
      const conn = { sub: t.sub, req, res, status: 200, since: publishedIds.length, seen: new Set(), closed: false, disabled: false, paused, stalled, history: 0 };
      conns.push(conn);
      if (!stalled) current.set(t.sub, conn);
      if (paused) { res.pause(); resolve(conn); return; }
      res.setEncoding('utf8'); let buf = '';
      res.on('data', part => {
        buf += part;
        for (let end; (end = buf.indexOf('\n\n')) >= 0;) {
          const frame = buf.slice(0, end); buf = buf.slice(end + 2);
          const m = frame.match(/^event: (\w+)\ndata: (.*)$/);
          if (!m) continue;
          if (m[1] === 'ready') conn.history = JSON.parse(m[2]).length;
          if (m[1] === 'message') conn.seen.add(JSON.parse(m[2]).id);
          if (m[1] === 'disabled') conn.disabled = true;
        }
      });
      res.on('close', () => { conn.closed = true; });
      resolve(conn);
    });
    req.on('error', err => { clearTimeout(gate); reject(err); });
  });
  return attempt();
}
const send = (i, body, retry = randomUUID()) => request(port, '/messages', { method: 'POST', auth: token(i).auth, data: { body, retry } });

const samples = [];
const fiveMin = [];
let sampling = true;
async function sampler(startedAt) {
  let lastSummary = 0;
  while (sampling) {
    let row = { elapsedSec: Math.round((Date.now() - startedAt) / 1000), rssMiB: null, eventLoopLagMs: null, storeBytes: null, liveStreams: null, published: publishedIds.length, spectatorsShort: null, stalledDropped: null };
    try {
      const s = await ask('stats');
      const live = conns.filter(c => c.status === 200 && !c.closed && !c.paused && !c.stalled);
      row.rssMiB = Math.round(s.currentRss / 1048576);
      row.eventLoopLagMs = s.lagMs;
      row.liveStreams = s.stats.current;
      row.stalledDropped = s.stats.stalledDropped;
      row.storeBytes = (await stat(storePath)).size;
      row.spectatorsShort = live.filter(c => c.seen.size !== publishedIds.length - c.since).length;
    } catch (e) { console.error('sample failed:', e.message); }
    samples.push(row);
    await appendFile(join(OUT, 'timeline.ndjson'), JSON.stringify(row) + '\n');
    if (row.elapsedSec - lastSummary >= SUMMARY_MS / 1000) {
      lastSummary = row.elapsedSec;
      const window = samples.filter(s => s.elapsedSec > row.elapsedSec - SUMMARY_MS / 1000);
      const pick = (k) => { const v = window.map(s => s[k]).filter(Number.isFinite); return v.length ? { min: Math.min(...v), max: Math.max(...v) } : null; };
      const line = `- t+${Math.round(row.elapsedSec / 60)} min: rss ${pick('rssMiB')?.min}-${pick('rssMiB')?.max} MiB, lag max ${pick('eventLoopLagMs')?.max} ms, store ${pick('storeBytes')?.min}-${pick('storeBytes')?.max} B, live ${row.liveStreams}, short spectators ${row.spectatorsShort}, published ${row.published}`;
      fiveMin.push(line);
      await appendFile(join(OUT, 'five-minute.md'), line + '\n');
    }
    await sleep(SAMPLE_MS);
  }
}

let failures = 0;
try {
  const [{ port: p }] = [await nextMessage()]; port = p;
  await ask('enable');
  const startedAt = Date.now();
  const t0 = performance.now();
  const at = ms => sleep(Math.max(0, ms - (performance.now() - t0)));

  const normal = [], stalled = [];
  for (let s = 1; s <= CLIENTS; s += 25) {
    const batch = await Promise.all(Array.from({ length: 25 }, (_, j) => { const i = s + j; return i <= STALLED ? connect(i, { stalled: true }) : connect(i); }));
    batch.forEach((c, j) => { const i = s + j; if (i <= STALLED) stalled.push(c); else normal.push(c); });
    await sleep(150);
  }
  check('100 spectators admitted', normal.concat(stalled).filter(c => c.status === 200).length === 100, `${normal.length} normal, ${stalled.length} stalled`);
  const extra = await Promise.all(Array.from({ length: 25 }, (_, j) => connect(101 + j)));
  check('extra admissions refused at the cap', extra.filter(c => c.status === 429).length === 25, extra.map(c => c.status).join(','));

  const samplingTask = sampler(startedAt);
  const renewals = (async () => {
    for (let elapsed = renewalEvery; elapsed < runSec * 1000; elapsed += renewalEvery) {
      await at(elapsed);
      const live = [...current.values()].filter(c => !c.closed);
      const statuses = [];
      for (let k = 0; k < live.length; k += 10) {
        const group = live.slice(k, k + 10);
        statuses.push(...await Promise.all(group.map(async c => {
          c.intentional = true; c.req.destroy();
          await sleep(200);
          const fresh = await connect(Number(c.sub.slice(1)));
          if (fresh.status === 200) current.set(c.sub, fresh);
          return fresh.status;
        })));
        await sleep(300);
      }
      check(`renewal wave at ${Math.round(elapsed / 1000)}s re-admitted every spectator`, statuses.length > 0 && statuses.every(s => s === 200), `${statuses.filter(s => s === 200).length}/${statuses.length} renewed`);
    }
  })();

  let n = 0, lastPostStatus = null;
  const end = t0 + runSec * 1000;
  while (performance.now() < end - 500) {
    const body = `تعليق مستمر ${++n} ` + 'ا'.repeat(360);
    try { const r = await send(3 + (n % 95), body); lastPostStatus = r.status; if (r.status === 201) publishedIds.push(r.body.id); } catch { lastPostStatus = 'error'; }
    await sleep(500);
  }
  await renewals;
  sampling = false;
  await samplingTask;

  const live = [...current.values()].filter(c => !c.closed);
  const short = live.filter(c => c.seen.size !== publishedIds.length - c.since);
  check('chat still serving at the end of the run', live.length > 0 && lastPostStatus === 201, `live ${live.length}, last write ${lastPostStatus}`);
  check('every connected spectator received every message published since it connected', live.length > 0 && short.length === 0, `${live.length - short.length}/${live.length} exact, published ${publishedIds.length}`);
  check('the run carried load for its whole length', publishedIds.length >= Math.floor(runSec * 0.8), `${publishedIds.length} published, at least ${Math.floor(runSec * 0.8)} needed`);
  const stalledDropped = conns.filter(c => c.stalled && c.closed).length;
  check('stalled transport dropped by the backlog cap', stalledDropped >= 1, `${stalledDropped}/${stalled.length}`);
  const expectedSamples = Math.floor((runSec * 1000) / SAMPLE_MS);
  const complete = samples.filter(s => s.rssMiB !== null && s.eventLoopLagMs !== null && s.storeBytes !== null);
  check('no sample is missing', complete.length >= expectedSamples - 2, `${complete.length} complete of ${expectedSamples} expected`);
  const store = samples.map(s => s.storeBytes).filter(Number.isFinite);
  const rss = samples.map(s => s.rssMiB).filter(Number.isFinite);
  const lag = samples.map(s => s.eventLoopLagMs).filter(Number.isFinite);
  const storeGrowth = store.at(-1) - store[Math.min(store.length - 1, 240)];
  check('store stayed bounded by retention', store.at(-1) < 8 * 1048576 && storeGrowth < 2 * 1048576, `final ${store.at(-1)} bytes, growth after the first hour ${storeGrowth} bytes, cap 8 MiB`);

  const before = await ask('stats');
  const survivors = [...current.values()].filter(c => !c.closed);
  await ask('disable');
  await sleep(300);
  check('shutdown ended every live stream', survivors.length > 0 && survivors.every(c => c.disabled), `${survivors.filter(c => c.disabled).length}/${survivors.length}`);
  check('shutdown rejected new connections', (await connect(3)).status === 503, 'expect 503');
  check('shutdown rejected new writes', (await send(3, 'بعد الإيقاف')).status === 503, 'expect 503');

  const hourOf = (from, to) => { const w = samples.filter(s => s.elapsedSec >= from && s.elapsedSec < to); const p = (k) => { const v = w.map(s => s[k]).filter(Number.isFinite); return v.length ? { min: Math.min(...v), max: Math.max(...v), avg: Math.round(v.reduce((a, b) => a + b, 0) / v.length) } : null; }; return { samples: w.length, rssMiB: p('rssMiB'), eventLoopLagMs: p('eventLoopLagMs'), storeBytes: p('storeBytes'), liveStreams: p('liveStreams') }; };
  const summary = {
    minutes, runSec, renewalEverySec: renewalEvery / 1000,
    publishedMessages: publishedIds.length, admittedSessions: conns.filter(c => c.status === 200).length,
    peakSimultaneousStreams: before.stats.peak, liveAtShutdown: before.stats.current,
    samples: samples.length, stalledDropped,
    firstHour: hourOf(0, 3600), lastHour: hourOf(Math.max(0, runSec - 3600), runSec),
    peak: { rssMiB: Math.max(...rss), eventLoopLagMs: Math.max(...lag), storeBytes: Math.max(...store) },
    final: { rssMiB: rss.at(-1), eventLoopLagMs: lag.at(-1), storeBytes: store.at(-1) },
    fiveMinute: fiveMin, checks
  };
  await writeFile(join(OUT, 'results.json'), JSON.stringify(summary, null, 2));
  await writeFile(join(OUT, 'summary.md'), [
    '# Spectator chat multi-hour soak', '',
    `${minutes} minutes, ${before.stats.peak} peak streams, ${publishedIds.length} messages published, ${conns.filter(c => c.status === 200).length} admitted sessions.`, '',
    `- memory: first hour ${JSON.stringify(summary.firstHour.rssMiB)}, last hour ${JSON.stringify(summary.lastHour.rssMiB)}, peak ${summary.peak.rssMiB} MiB`,
    `- event-loop lag: first hour ${JSON.stringify(summary.firstHour.eventLoopLagMs)}, last hour ${JSON.stringify(summary.lastHour.eventLoopLagMs)}, peak ${summary.peak.eventLoopLagMs} ms`,
    `- store size: first hour ${JSON.stringify(summary.firstHour.storeBytes)}, last hour ${JSON.stringify(summary.lastHour.storeBytes)}, peak ${summary.peak.storeBytes} bytes, final ${summary.final.storeBytes} bytes`,
    '', '## Checks', '', ...checks.map(c => `- ${c.ok ? 'PASS' : 'FAIL'} ${c.name} — ${c.detail}`), '',
    '## Five-minute trend', '', ...fiveMin, ''
  ].join('\n'));
  failures = checks.filter(c => !c.ok).length;
  console.log(JSON.stringify(summary, null, 2));
} catch (e) {
  failures++;
  console.error('SOAK ABORTED:', e.stack ?? e.message);
  await writeFile(join(OUT, 'aborted.json'), JSON.stringify({ error: String(e.message), checks, samples }, null, 2)).catch(() => {});
  await writeFile(join(OUT, 'summary.md'), ['# Spectator chat multi-hour soak', '', `ABORTED after ${samples.length} samples: ${e.message}`, '', ...checks.map(c => `- ${c.ok ? 'PASS' : 'FAIL'} ${c.name} — ${c.detail}`), '', '## Five-minute trend', '', ...fiveMin].join('\n')).catch(() => {});
} finally {
  sampling = false;
  conns.forEach(c => { try { c.req.destroy(); } catch {} });
  if (fan.exitCode === null && !fan.signalCode) { const done = once(fan, 'exit'); try { fan.send('stop'); } catch {} const hard = setTimeout(() => fan.kill('SIGKILL'), 5000); await done; clearTimeout(hard); }
}
if (failures > 0) { console.error(`${failures} check(s) failed`); process.exit(1); }
console.log('soak passed');
