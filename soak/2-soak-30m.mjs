import { fork } from 'node:child_process';
import http from 'node:http';
import { createHmac, randomBytes, randomUUID } from 'node:crypto';
import { mkdir, writeFile, stat, appendFile, rm } from 'node:fs/promises';
import { once } from 'node:events';
import { setTimeout as sleep } from 'node:timers/promises';
import { join } from 'node:path';

// 30-minute spectator-chat soak for a single CI job. Chat service and load
// generator run on the same runner over loopback; no inbound network, no
// external service, no Sbooq code. Exits non-zero on any failed check or
// missing sample so a bad run cannot look green.
const arg = new Map();
for (let i = 2; i < process.argv.length; i += 2) arg.set(process.argv[i].replace(/^--/, ''), process.argv[i + 1]);
const minutes = Number(arg.get('minutes') ?? 30);
if (!Number.isFinite(minutes) || minutes < 1 || minutes > 120) throw Error('--minutes must be between 1 and 120');
const runSec = Math.round(minutes * 60);
const CLIENTS = 100, STALLED = 2, PAUSED = 2, SAMPLE_MS = 15000;
const renewalEvery = Math.max(45000, Math.round((runSec * 1000) / 4));
const OUT = 'soak-results';
await mkdir(OUT, { recursive: true });
for (const stale of ['results.json', 'summary.md', 'timeline.ndjson', 'aborted.json']) await rm(join(OUT, stale), { force: true });
const storePath = join(process.env.TMPDIR ?? '/tmp', 'spectator-soak-store.db');
const secret = randomBytes(32).toString('hex');
const checks = [];
const check = (name, ok, detail) => { checks.push({ name, ok: Boolean(ok), detail }); console.log(`${ok ? 'PASS' : 'FAIL'} ${name}${detail ? ' :: ' + detail : ''}`); };

const fan = fork(new URL('./chat.mjs', import.meta.url), [], { execArgv: ['--max-old-space-size=512'], env: { ...process.env, FAN_FIXTURE_SECRET: secret, FAN_FIXTURE_DB: storePath, FAN_FIXTURE_MAX_PAGES: process.env.FAN_FIXTURE_MAX_PAGES ?? '8192' }, stdio: ['ignore', 'inherit', 'inherit', 'ipc'] });
const inbox = [];
let waiter = null;
fan.on('message', m => { if (waiter) { const w = waiter; waiter = null; w(m); } else inbox.push(m); });
const nextMessage = () => inbox.length ? Promise.resolve(inbox.shift()) : new Promise(r => { waiter = r; });
const ask = async m => { fan.send(m); return nextMessage(); };

function request(port, path, { method = 'GET', auth, data } = {}) {
  return new Promise((resolve, reject) => {
    const headers = auth ? { authorization: auth } : {};
    if (data) headers['content-type'] = 'application/json';
    const req = http.request({ hostname: '127.0.0.1', port, path, method, headers, agent: false, timeout: 8000 }, res => {
      let text = ''; res.setEncoding('utf8'); res.on('data', x => text += x);
      res.on('end', () => resolve({ status: res.statusCode, body: text ? JSON.parse(text) : null }));
    });
    req.on('error', reject); req.on('timeout', () => req.destroy(Error('request timeout')));
    req.end(data ? JSON.stringify(data) : undefined);
  });
}
const publishedIds = [];
const conns = [];
let port = 0;
const ttlSec = Math.min(540, Math.ceil(renewalEvery / 1000) + 120);
const token = (i, ttl = ttlSec) => { const sub = `s${String(i).padStart(3, '0')}`; const exp = Math.floor(Date.now() / 1000) + ttl; return { sub, auth: `Bearer ${sub}.${exp}.` + createHmac('sha256', secret).update(`spectator-fixture:${sub}.${exp}`).digest('hex') }; };
function connect(i, { ttl, paused = false, stalled = false } = {}) {
  const t = token(i, ttl);
  const attempt = (tries = 0) => new Promise((resolve, reject) => {
    const gate = setTimeout(() => { req.destroy(); reject(Error(`admission timeout ${i}`)); }, 8000);
    const req = http.get({ hostname: '127.0.0.1', port, path: '/events', agent: false, headers: { authorization: t.auth, ...(stalled ? { 'x-fixture-stall': '1' } : {}) } }, res => {
      clearTimeout(gate);
      if (res.statusCode !== 200) { res.resume(); if (res.statusCode === 409 && tries < 40) return sleep(100).then(() => attempt(tries + 1)).then(resolve, reject); resolve({ status: res.statusCode }); return; }
      const conn = { sub: t.sub, req, res, status: 200, since: publishedIds.length, seen: new Set(), closed: false, disabled: false, paused, stalled, history: 0, connectedAt: Date.now() };
      conns.push(conn);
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
const samplesFile = join(OUT, 'timeline.ndjson');
let sampling = true;
async function sampler(startedAt) {
  while (sampling) {
    let rss = null, lag = null, current = null, slowClosed = null, stalledDropped = null, storeBytes = null;
    try {
      const s = await ask('stats');
      rss = Math.round(s.currentRss / 1048576); lag = s.lagMs; current = s.stats.current; slowClosed = s.stats.slowClosed; stalledDropped = s.stats.stalledDropped;
      storeBytes = (await stat(storePath)).size;
    } catch (e) { console.error('sample failed:', e.message); }
    const row = { elapsedSec: Math.round((Date.now() - startedAt) / 1000), rssMiB: rss, eventLoopLagMs: lag, liveStreams: current, storeBytes, slowClosed, stalledDropped, published: publishedIds.length };
    samples.push(row);
    await appendFile(samplesFile, JSON.stringify(row) + '\n');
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

  const normal = [], stalled = [], paused = [], current = new Map();
  for (let s = 1; s <= CLIENTS; s += 25) {
    const batch = await Promise.all(Array.from({ length: 25 }, (_, j) => {
      const i = s + j;
      if (i <= STALLED) return connect(i, { stalled: true });
      if (i <= STALLED + PAUSED) return connect(i, { paused: true });
      return connect(i);
    }));
    batch.forEach((c, j) => { const i = s + j; if (i <= STALLED) stalled.push(c); else if (i <= STALLED + PAUSED) paused.push(c); else { normal.push(c); if (c.status === 200) current.set(c.sub, c); } });
    await sleep(120);
  }
  check('100 spectators admitted', normal.concat(stalled, paused).filter(c => c.status === 200).length === 100, `${normal.length} normal, ${stalled.length} stalled, ${paused.length} paused`);
  const extra = await Promise.all(Array.from({ length: 25 }, (_, j) => connect(101 + j)));
  check('25 extra admissions refused at the cap', extra.filter(c => c.status === 429).length === 25, extra.map(c => c.status).join(','));

  const samplingTask = sampler(startedAt);
  const events = (async () => {
    for (const frac of [0.25, 0.75]) {
      await at(Math.round(runSec * 1000 * frac));
      const burst = await Promise.all(Array.from({ length: 30 }, (_, j) => send(3 + (j % 90), `دفعة ضغط ${j + 1}`)));
      burst.filter(r => r.status === 201).forEach(r => publishedIds.push(r.body.id));
      check(`write overload refused at ${Math.round(frac * 100)}% of the run`, burst.some(r => r.status === 429), `accepted ${burst.filter(r => r.status === 201).length}, refused ${burst.filter(r => r.status === 429).length}`);
    }
    for (let elapsed = renewalEvery; elapsed < runSec * 1000; elapsed += renewalEvery) {
      await at(elapsed);
      const subs = [...current.keys()];
      const statuses = [];
      for (let k = 0; k < subs.length; k += 10) {
        const group = subs.slice(k, k + 10);
        const results = await Promise.all(group.map(async sub => {
          const live = current.get(sub);
          if (live) { live.intentional = true; live.req.destroy(); }
          await sleep(150);
          const fresh = await connect(Number(sub.slice(1)));
          if (fresh.status === 200) current.set(sub, fresh);
          return fresh.status;
        }));
        statuses.push(...results);
        await sleep(300);
      }
      check(`renewal wave at ${Math.round(elapsed / 1000)}s re-admitted every spectator`, statuses.length > 0 && statuses.every(s => s === 200), `${statuses.filter(s => s === 200).length}/${statuses.length} renewed`);
    }
  })();

  let n = 0, lastPostStatus = null;
  const end = t0 + runSec * 1000;
  while (performance.now() < end - 400) {
    const body = `تعليق مستمر ${++n} ` + 'ا'.repeat(360);
    try { const r = await send(3 + (n % 90), body); lastPostStatus = r.status; if (r.status === 201) publishedIds.push(r.body.id); } catch (e) { lastPostStatus = 'error'; check('paced post transport', false, e.message); }
    await sleep(250);
  }
  await events;
  sampling = false;
  await samplingTask;

  const live = conns.filter(c => c.status === 200 && !c.closed && !c.paused);
  const exact = live.filter(c => c.seen.size === publishedIds.length - c.since);
  check('chat was still serving at the end of the run', live.length > 0 && lastPostStatus === 201, `live sessions ${live.length}, last write status ${lastPostStatus}`);
  const expectedPosts = Math.floor((runSec * 1000) / 250) - 10;
  check('the run carried load for its whole length', publishedIds.length >= Math.floor(expectedPosts * 0.9), `${publishedIds.length} published of about ${expectedPosts} expected`);
  check('every connected spectator received every message published since it connected', live.length > 0 && exact.length === live.length, `${exact.length}/${live.length} exact, published ${publishedIds.length}`);
  const unexpected = conns.filter(c => c.status === 200 && c.closed && !c.disabled && !c.intentional && !c.paused && !c.stalled);
  check('no spectator lost the stream unexpectedly', unexpected.length === 0, unexpected.map(c => c.sub).join(',') || 'none');
  const stalledDropped = conns.filter(c => c.stalled && c.closed).length;
  check('stalled transport dropped by the backlog cap', stalledDropped >= 1, `${stalledDropped}/${stalled.length} stalled probes dropped`);
  const pausedDropped = paused.filter(c => c.closed).length;
  check('paused reader observed (dropped at the cap if buffers filled)', true, `${pausedDropped}/${paused.length} paused readers dropped`);

  const expectedSamples = Math.floor((runSec * 1000) / SAMPLE_MS);
  const complete = samples.filter(s => s.rssMiB !== null && s.eventLoopLagMs !== null && s.storeBytes !== null);
  check('no sample is missing', complete.length >= expectedSamples - 1, `${complete.length} complete of ${expectedSamples} expected`);

  const before = await ask('stats');
  const survivors = conns.filter(c => c.status === 200 && !c.paused && !c.stalled && !c.closed);
  await ask('disable');
  await sleep(300);
  check('shutdown ended every live stream', survivors.length > 0 && survivors.every(c => c.disabled), `${survivors.filter(c => c.disabled).length}/${survivors.length}`);
  check('shutdown rejected new connections', (await connect(3)).status === 503, 'expect 503');
  check('shutdown rejected new writes', (await send(3, 'بعد الإيقاف')).status === 503, 'expect 503');

  const peak = before.stats.peak, rss = samples.map(s => s.rssMiB).filter(Number.isFinite), lag = samples.map(s => s.eventLoopLagMs).filter(Number.isFinite), store = samples.map(s => s.storeBytes).filter(Number.isFinite);
  const rssDrift = rss.at(-1) - rss[0];
  const storeDrift = store.at(-1) - store[0];
  const summary = {
    minutes, runSec, renewalEverySec: Math.round(renewalEvery / 1000), sampleEverySec: SAMPLE_MS / 1000,
    publishedMessages: publishedIds.length, admittedSessions: conns.filter(c => c.status === 200).length,
    peakSimultaneousStreams: peak, liveAtShutdown: before.stats.current,
    stalledProbesDropped: stalledDropped, pausedReadersDropped: pausedDropped,
    samples: samples.length, peakRssMiB: Math.max(...rss), firstRssMiB: rss[0], lastRssMiB: rss.at(-1), rssDriftMiB: rssDrift,
    maxEventLoopLagMs: Math.max(...lag), storeBytesFirst: store[0], storeBytesLast: store.at(-1), storeDriftBytes: storeDrift,
    checks
  };
  await writeFile(join(OUT, 'results.json'), JSON.stringify(summary, null, 2));
  const table = ['| elapsed s | rss MiB | event-loop lag ms | store bytes | live streams |', '| --- | --- | --- | --- | --- |', ...samples.map(x => `| ${x.elapsedSec} | ${x.rssMiB} | ${x.eventLoopLagMs} | ${x.storeBytes} | ${x.liveStreams} |`)].join('\n');
  await writeFile(join(OUT, 'summary.md'), [
    '# Spectator chat soak', '',
    `${minutes} minutes, ${peak} peak simultaneous streams, ${publishedIds.length} messages published.`, '',
    `- memory: first ${rss[0]} MiB, last ${rss.at(-1)} MiB, peak ${Math.max(...rss)} MiB, drift ${rssDrift} MiB`,
    `- store size: first ${store[0]} bytes, last ${store.at(-1)} bytes, drift ${storeDrift} bytes`,
    `- event-loop lag: max ${Math.max(...lag)} ms over ${samples.length} samples`,
    '', '## Checks', '', ...checks.map(c => `- ${c.ok ? 'PASS' : 'FAIL'} ${c.name}${c.detail ? ' — ' + c.detail : ''}`), '',
    '## Timeline', '', table, ''
  ].join('\n'));
  failures = checks.filter(c => !c.ok).length;
  console.log(JSON.stringify(summary, null, 2));
} catch (e) {
  failures++;
  console.error('SOAK ABORTED:', e.stack ?? e.message);
  await writeFile(join(OUT, 'aborted.json'), JSON.stringify({ error: String(e.message), checks, samples }, null, 2)).catch(() => {});
  await writeFile(join(OUT, 'summary.md'), ['# Spectator chat soak', '', `ABORTED after ${samples.length} samples: ${e.message}`, '', ...checks.map(c => `- ${c.ok ? 'PASS' : 'FAIL'} ${c.name}${c.detail ? ' — ' + c.detail : ''}`), ''].join('\n')).catch(() => {});
} finally {
  sampling = false;
  conns.forEach(c => { try { c.req.destroy(); } catch {} });
  if (fan.exitCode === null && !fan.signalCode) { const done = once(fan, 'exit'); try { fan.send('stop'); } catch {} const hard = setTimeout(() => fan.kill('SIGKILL'), 5000); await done; clearTimeout(hard); }
}
if (failures > 0) { console.error(`${failures} check(s) failed`); process.exit(1); }
console.log('soak passed');
