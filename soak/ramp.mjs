import { fork } from 'node:child_process';
import http from 'node:http';
import { createHmac, randomBytes, randomUUID } from 'node:crypto';
import { mkdir, writeFile, appendFile, readFile } from 'node:fs/promises';
import { cpus } from 'node:os';
import { once } from 'node:events';
import { setTimeout as sleep } from 'node:timers/promises';
import { join } from 'node:path';

// Ramp test: hold a growing number of spectator streams against one chat
// process and record, per step, live streams, chat RSS, chat event-loop lag,
// per-spectator delivery exactness, refused admissions and dropped connections.
// The load generator is multi-process on purpose, so its own saturation can be
// told apart from the chat's. Not the Sbooq application.

const role = process.argv.includes('--role=client') ? 'client' : 'parent';
const arg = new Map();
for (let i = 2; i < process.argv.length; i += 2) if (process.argv[i].startsWith('--')) arg.set(process.argv[i].replace(/^--/, ''), process.argv[i + 1]);

if (role === 'client') {
  const port = Number(process.env.RAMP_PORT);
  const secret = process.env.RAMP_SECRET;
  const token = (i) => { const sub = `r${String(i).padStart(6, '0')}`; const exp = Math.floor(Date.now() / 1000) + 300; return `Bearer ${sub}.${exp}.` + createHmac('sha256', secret).update(`spectator-fixture:${sub}.${exp}`).digest('hex'); };
  const conns = [];
  let lagMax = 0, lastTick = performance.now();
  setInterval(() => { const now = performance.now(); const drift = now - lastTick - 500; if (drift > lagMax) lagMax = drift; lastTick = now; }, 500).unref();
  function open(from, count) {
    const jobs = [];
    for (let k = 0; k < count; k++) {
      const i = from + k;
      jobs.push(new Promise((resolve) => {
        const req = http.get({ hostname: '127.0.0.1', port, path: '/events', agent: false, headers: { authorization: token(i) }, timeout: 20000 }, res => {
          if (res.statusCode !== 200) { res.resume(); resolve({ status: res.statusCode }); return; }
          const c = { sub: i, count: 0, closed: false, req, res };
          conns.push(c);
          res.setEncoding('utf8'); let buf = '';
          res.on('data', part => { buf += part; for (let e; (e = buf.indexOf('\n\n')) >= 0;) { const f = buf.slice(0, e); buf = buf.slice(e + 2); if (f.startsWith('event: message')) c.count++; } });
          res.on('close', () => { c.closed = true; });
          resolve({ status: 200 });
        });
        req.on('error', () => resolve({ status: 'error' }));
        req.on('timeout', () => { req.destroy(); resolve({ status: 'timeout' }); });
      }));
    }
    return Promise.all(jobs);
  }
  process.on('message', async (m) => {
    if (m.cmd === 'open') { const results = await open(m.from, m.count); process.send({ ok: true, opened: results.filter(r => r.status === 200).length, failures: results.filter(r => r.status !== 200).map(r => r.status) }); }
    if (m.cmd === 'mark') { conns.forEach(c => { c.count = 0; }); lagMax = 0; process.send({ ok: true }); }
    if (m.cmd === 'stats') {
      const counts = conns.map(c => c.count);
      process.send({ ok: true, open: conns.filter(c => !c.closed).length, total: conns.length, closed: conns.filter(c => c.closed).length, min: counts.length ? Math.min(...counts) : 0, max: counts.length ? Math.max(...counts) : 0, short: counts.filter(x => x < (m.expected ?? 0)).length, lagMs: Math.round(lagMax), rssMiB: Math.round(process.memoryUsage().rss / 1048576) });
    }
    if (m.cmd === 'stop') { conns.forEach(c => { try { c.req.destroy(); } catch {} }); process.exit(0); }
  });
} else {
  const OUT = 'ramp-results';
  await mkdir(OUT, { recursive: true });
  const steps = (arg.get('steps') ?? '200,500,1000,2000,3000,5000').split(',').map(Number);
  const stepMs = Number(arg.get('step-ms') ?? 75000);
  const postsPerSec = Number(arg.get('posts-per-sec') ?? 2);
  const clients = Number(arg.get('clients') ?? Math.min(4, Math.max(2, cpus().length - 1)));
  const secret = randomBytes(32).toString('hex');
  const store = join(process.env.TMPDIR ?? '/tmp', 'ramp-chat-store.db');
  const checks = [];
  const check = (name, ok, detail) => { checks.push({ name, ok: Boolean(ok), detail }); console.log(`${ok ? 'PASS' : 'FAIL'} ${name} :: ${detail}`); };

  const chat = fork(new URL('./chat-ramp.mjs', import.meta.url), [], { execArgv: ['--max-old-space-size=2048'], env: { ...process.env, FAN_FIXTURE_SECRET: secret, FAN_FIXTURE_DB: store, FAN_FIXTURE_LIMIT: '20000', FAN_FIXTURE_MAXCONN: '20000', FAN_FIXTURE_MAX_PAGES: '8192' }, stdio: ['ignore', 'inherit', 'inherit', 'ipc'] });
  const chatInbox = []; let chatWaiter = null;
  chat.on('message', m => { if (chatWaiter) { const w = chatWaiter; chatWaiter = null; w(m); } else chatInbox.push(m); });
  const chatNext = () => chatInbox.length ? Promise.resolve(chatInbox.shift()) : new Promise(r => { chatWaiter = r; });
  const ask = async m => { chat.send(m); return chatNext(); };

  const workers = [];
  const workerCall = (w, msg) => new Promise(resolve => { w.once('message', resolve); w.send(msg); });
  const token = (i) => { const sub = `r${String(i).padStart(6, '0')}`; const exp = Math.floor(Date.now() / 1000) + 300; return `Bearer ${sub}.${exp}.` + createHmac('sha256', secret).update(`spectator-fixture:${sub}.${exp}`).digest('hex'); };
  const post = (i, body) => new Promise((resolve, reject) => {
    const req = http.request({ hostname: '127.0.0.1', port, path: '/messages', method: 'POST', agent: false, timeout: 15000, headers: { authorization: token(i), 'content-type': 'application/json' } }, res => { let t = ''; res.setEncoding('utf8'); res.on('data', x => t += x); res.on('end', () => resolve({ status: res.statusCode, body: t ? JSON.parse(t) : null })); });
    req.on('error', reject); req.on('timeout', () => req.destroy(Error('post timeout')));
    req.end(JSON.stringify({ body, retry: randomUUID() }));
  });
  const cpuSeconds = async (pid) => { try { const s = await readFile(`/proc/${pid}/stat`, 'utf8'); const f = s.slice(s.lastIndexOf(')') + 2).split(' '); return (Number(f[11]) + Number(f[12])) / 100; } catch { return null; } };

  let port = 0;
  const results = [];
  try {
    const [{ port: p }] = [await chatNext()]; port = p;
    for (let k = 0; k < clients; k++) {
      const w = fork(new URL(import.meta.url), ['--role=client'], { execArgv: ['--max-old-space-size=3072'], env: { ...process.env, RAMP_PORT: String(port), RAMP_SECRET: secret }, stdio: ['ignore', 'inherit', 'inherit', 'ipc'] });
      workers.push(w);
    }
    await ask('enable');
    let opened = 0, writer = 0;
    for (const target of steps) {
      const need = target - opened;
      const per = Math.ceil(need / workers.length);
      const opens = await Promise.all(workers.map((w, idx) => workerCall(w, { cmd: 'open', from: opened + idx * per, count: Math.min(per, Math.max(0, target - opened - idx * per)) })));
      const openedNow = opens.reduce((n, r) => n + r.opened, 0);
      const failures = opens.flatMap(r => r.failures);
      opened += openedNow;
      const admitted = (await ask('stats')).stats.current;
      await sleep(10000);
      await Promise.all(workers.map(w => workerCall(w, { cmd: 'mark' })));
      const cpuStart = await cpuSeconds(chat.pid);
      const chatSamples = []; let posts = 0, refused = 0, failed = 0;
      const t0 = Date.now();
      while (Date.now() - t0 < stepMs - 15000) {
        writer = (writer + 1) % 100;
        try { const r = await post(writer + 1, `تحميل ${target} رسالة ${posts + 1}`); if (r.status === 201) posts++; else if (r.status === 429) refused++; else failed++; } catch { failed++; }
        if (posts % 10 === 0) { const s = await ask('stats'); chatSamples.push({ rss: Math.round(s.currentRss / 1048576), lag: s.lagMs, live: s.stats.current }); }
        await sleep(Math.round(1000 / postsPerSec));
      }
      const cpuEnd = await cpuSeconds(chat.pid);
      const stats = await Promise.all(workers.map(w => workerCall(w, { cmd: 'stats', expected: posts })));
      const chatEnd = await ask('stats');
      const liveStreams = chatEnd.stats.current;
      const chatLag = Math.max(...chatSamples.map(s => s.lag), chatEnd.lagMs);
      const chatRss = Math.max(...chatSamples.map(s => s.rss), Math.round(chatEnd.currentRss / 1048576));
      const genLag = Math.max(...stats.map(s => s.lagMs));
      const closed = stats.reduce((n, s) => n + s.closed, 0);
      const short = stats.reduce((n, s) => n + s.short, 0);
      const minSeen = Math.min(...stats.map(s => s.min));
      const cpu = cpuStart !== null && cpuEnd !== null ? Math.round((cpuEnd - cpuStart) * 100 / ((Date.now() - t0) / 1000)) : null;
      const row = { target, opened, admitted, liveStreams, posts, refused, failed, chatRssMiB: chatRss, chatLagMs: chatLag, chatCpuPercent: cpu, generatorLagMs: genLag, generatorRssMiB: stats.reduce((n, s) => n + s.rssMiB, 0), closedStreams: closed, spectatorsShort: short, minSeenPerSpectator: minSeen, openFailures: failures.slice(0, 5), openFailureCount: failures.length };
      results.push(row);
      console.log(JSON.stringify(row));
      await appendFile(join(OUT, 'ramp.ndjson'), JSON.stringify(row) + '\n');
      const chatDegraded = closed > 0 || short > 0 || chatLag > 200 || !Number.isFinite(liveStreams) || liveStreams < target * 0.95;
      const genDegraded = genLag > 200 || failures.length > 0;
      if (chatDegraded || genDegraded) {
        const cause = chatDegraded ? 'chat' : 'generator';
        console.log(`STOP at ${target}: ${cause} degraded`);
        await writeFile(join(OUT, 'verdict.json'), JSON.stringify({ stoppedAt: target, cause, results }, null, 2));
        break;
      }
    }
    await ask('disable');
    await writeFile(join(OUT, 'ramp.json'), JSON.stringify({ steps, stepMs, postsPerSec, clients, results }, null, 2));
  } finally {
    for (const w of workers) { try { w.send({ cmd: 'stop' }); } catch {} }
    if (chat.exitCode === null && !chat.signalCode) { const done = once(chat, 'exit'); try { chat.send('stop'); } catch {} const hard = setTimeout(() => chat.kill('SIGKILL'), 5000); await done; clearTimeout(hard); }
  }
}
