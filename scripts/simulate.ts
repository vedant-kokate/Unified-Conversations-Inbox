// Load simulation against a running server (npm run sim:server). Plays customers (inbound webhooks, with
// duplicates and bursts), agents (replies, reads, inbox paging) and agent screens (sockets). The mock provider
// in the server plays the status callbacks. Records ground truth as it goes, then verifies it against the DB.
//   npm run sim:run -- --rate 500 --duration 120        fixed rate
//   npm run sim:run -- --rate 200 --ramp                 x1.5 every --step seconds until it degrades
import { randomUUID } from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { Queue } from 'bullmq';
import { io as connect, type Socket } from 'socket.io-client';
import { signToken } from '../src/auth.js';
import { config } from '../src/config.js';
import { sql } from '../src/db.js';
import { callbackPlan } from '../src/providers/mock.js';
import { createRedis, redis } from '../src/redis.js';
import { Stats, summarize, type Summary } from './sim/stats.js';

const { values: args } = parseArgs({
  options: {
    url: { type: 'string', default: 'http://127.0.0.1:3000' }, // not localhost: see sim.env
    rate: { type: 'string', default: '500' },
    duration: { type: 'string', default: '120' },
    ramp: { type: 'boolean', default: false },
    step: { type: 'string', default: '20' },
    'max-rate': { type: 'string', default: '20000' },
    hot: { type: 'string', default: '50' },
    sockets: { type: 'string', default: '2' },
  },
});
const BASE = args.url;
const RAMP_LIMITS = { p95Ms: 250, errorRate: 0.01, achieved: 0.9 };
const MAX_INFLIGHT = 5000;
const MIX = { inbound: 0.7, send: 0.1, inbox: 0.07, thread: 0.06, read: 0.03, patch: 0.02, probe: 0.02 };

const runId = randomUUID().slice(0, 8);
const stats = new Stats();
const rand = <T>(xs: readonly T[]) => xs[Math.floor(Math.random() * xs.length)]!;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// ---------- setup: targets from the backfilled data ----------
interface Target { id: string; locationId: string; phone: string | null; email: string | null; unreadCount: number }
const res = await fetch(`${BASE}/ready`).catch(() => null);
if (!res?.ok) throw new Error(`Server not ready at ${BASE}. Start it with: npm run sim:server`);

const sample = await sql<Target[]>`
  SELECT cv.id, cv.location_id, c.phone, c.email, cv.unread_count
  FROM conversations cv JOIN contacts c ON c.id = cv.contact_id ORDER BY random() LIMIT 5000`;
const locations = [...new Set(sample.map((t) => t.locationId))].sort();
if (sample.length === 0) throw new Error('No data. Run: npm run sim:backfill');
const hot = sample.filter((t) => t.phone).slice(0, Number(args.hot)); // contended: bursts of inbound, never read
const hotIds = new Set(hot.map((t) => t.id));
const calm = sample.filter((t) => !hotIds.has(t.id));
const tokens = new Map(locations.map((l) => [l, signToken({ agentId: 'sim_agent', locationId: l })]));
// New customers get numbers above every existing +9179… number, so a "new" number is never an existing contact.
const [{ maxPhone } = { maxPhone: null }] = await sql<{ maxPhone: string | null }[]>`SELECT max(phone) AS max_phone FROM contacts WHERE phone LIKE '+9179%'`;
let nextPhone = maxPhone ? Number(maxPhone.slice(5)) + 1 : 0;

// ---------- ground truth ----------
interface InboundRec { body: object; key?: string; acked: boolean; t0: number; retried?: boolean }
const inbound = new Map<string, InboundRec>(); // providerMessageId -> record
const expectedNewUnread = new Map<string, number>(); // conversation key -> unique inbound sent
const newContacts = new Map<string, { locationId: string; phone: string }>();
const outboundIds: string[] = [];
const counters = { duplicatesSent: 0, duplicateResponses: 0, firstResponses: 0, probes: 0, probeLeaks: 0, skipped: 0, shed: 0 };
const errorSamples: Record<string, string> = {}; // first message per connection-error code
const wsDelivery: number[] = [];

// ---------- HTTP ----------
async function call(op: string, method: string, path: string, opts: { token?: string; body?: object; expect?: number } = {}) {
  const t = performance.now();
  try {
    const res = await fetch(BASE + path, {
      method,
      headers: { ...(opts.body && { 'content-type': 'application/json' }), ...(opts.token && { authorization: `Bearer ${opts.token}` }) },
      body: opts.body && JSON.stringify(opts.body),
    });
    const json: any = await res.json().catch(() => null);
    if (res.status === 503) counters.shed++; // load shed by the server (under-pressure)
    stats.record(op, performance.now() - t, res.status === (opts.expect ?? 200), res.status);
    return { status: res.status, json };
  } catch (e) {
    const err = e as Error & { cause?: { code?: string; message?: string } };
    const code = err.cause?.code ?? err.name; // e.g. ECONNRESET, UND_ERR_SOCKET
    errorSamples[code] ??= err.cause?.message ?? err.message;
    stats.record(op, performance.now() - t, false, code);
    return { status: 0, json: null };
  }
}

const inflight = new Set<Promise<unknown>>();
const track = (p: Promise<unknown>) => {
  inflight.add(p);
  void p.finally(() => inflight.delete(p));
};

// ---------- operations ----------
function deliver(pid: string) {
  const rec = inbound.get(pid)!;
  return call('inbound', 'POST', '/webhooks/inbound', { body: rec.body }).then(({ status, json }) => {
    if (status !== 200) return;
    rec.acked = true;
    if (json.duplicate) counters.duplicateResponses++;
    else counters.firstResponses++;
  });
}

function sendInbound(locationId: string, phone: string | null, email: string | null, key?: string) {
  const pid = `sim_${runId}_${inbound.size}`;
  const channel = phone && email ? rand(['sms', 'whatsapp', 'email'] as const) : phone ? rand(['sms', 'whatsapp'] as const) : 'email';
  const from = channel === 'whatsapp' ? `whatsapp:${phone}` : channel === 'sms' ? phone! : Math.random() < 0.1 ? email!.toUpperCase() : email!;
  const late = Math.random() < 0.05 ? 10 * 60_000 * Math.random() : 0; // some arrive late with an older sentAt
  const body = { providerMessageId: pid, locationId, channel, from, to: 'business', body: `Sim message ${pid}`, sentAt: new Date(Date.now() - late).toISOString() };
  inbound.set(pid, { body, key, acked: false, t0: performance.now() });
  if (key) expectedNewUnread.set(key, (expectedNewUnread.get(key) ?? 0) + 1);

  track(deliver(pid));
  if (Math.random() < 0.1) { // the provider retries the webhook: right away (concurrent) or a bit later
    counters.duplicatesSent++;
    track(Math.random() < 0.5 ? deliver(pid) : sleep(Math.random() * 2000).then(() => deliver(pid)));
  }
}

const ops: Record<keyof typeof MIX, () => void> = {
  inbound() {
    const r = Math.random();
    if (r < 0.3) { // burst into a hot conversation
      const t = rand(hot);
      sendInbound(t.locationId, t.phone, null, t.id);
    } else if (r < 0.33) { // a brand-new customer sends 5 messages at once (races contact + conversation creation)
      const locationId = rand(locations);
      const phone = `+9179${String(nextPhone++).padStart(8, '0')}`;
      const key = `new:${locationId}:${phone}`;
      newContacts.set(key, { locationId, phone });
      for (let i = 0; i < 5; i++) sendInbound(locationId, phone, null, key);
    } else {
      const t = rand(calm);
      sendInbound(t.locationId, t.phone, t.email);
    }
  },
  send() {
    const t = rand(sample);
    const channel = t.phone ? rand(['sms', 'whatsapp'] as const) : 'email';
    track(call('send', 'POST', `/conversations/${t.id}/messages`, { token: tokens.get(t.locationId), body: { channel, body: 'Sim reply' }, expect: 202 })
      .then(({ status, json }) => status === 202 && outboundIds.push(json.id)));
  },
  inbox() {
    const loc = rand(locations);
    const filter = rand(['', '&status=open', '&assignedTo=agent_1']);
    track(call('inbox', 'GET', `/locations/${loc}/conversations?limit=20${filter}`, { token: tokens.get(loc) }).then(({ json }) => {
      if (json?.nextCursor && Math.random() < 0.3) return call('inbox_next_page', 'GET', `/locations/${loc}/conversations?limit=20${filter}&cursor=${json.nextCursor}`, { token: tokens.get(loc) });
    }));
  },
  thread() {
    const t = rand(sample);
    track(call('thread', 'GET', `/conversations/${t.id}/messages?limit=50`, { token: tokens.get(t.locationId) }));
  },
  read() {
    const t = rand(calm);
    track(call('read', 'POST', `/conversations/${t.id}/read`, { token: tokens.get(t.locationId) }));
  },
  patch() {
    const t = rand(calm);
    const body = rand([{ assignedTo: `agent_${1 + Math.floor(Math.random() * 5)}` }, { assignedTo: null }, { status: 'closed' }, { status: 'open' }]);
    track(call('patch', 'PATCH', `/conversations/${t.id}`, { token: tokens.get(t.locationId), body }));
  },
  probe() { // an agent of another location tries to read this thread: must be 404
    const t = rand(sample);
    const other = locations.find((l) => l !== t.locationId);
    if (!other) return;
    counters.probes++;
    track(call('probe_other_location', 'GET', `/conversations/${t.id}/messages`, { token: tokens.get(other), expect: 404 })
      .then(({ status }) => status >= 200 && status < 300 && counters.probeLeaks++)); // 404 = correct, 503 = shed; only data is a leak
  },
};
const opNames = Object.keys(MIX) as (keyof typeof MIX)[];
const pickOp = () => {
  let r = Math.random();
  for (const op of opNames) if ((r -= MIX[op]) < 0) return op;
  return 'inbound';
};

// ---------- agent screens (sockets) ----------
const ws = { events: 0, statusEvents: 0, leaks: 0, connected: 0 };
const seenCreated = new Set<string>();
const sockets: Socket[] = [];
for (const loc of locations) {
  for (let i = 0; i < Number(args.sockets); i++) {
    const s = connect(BASE, { auth: { token: tokens.get(loc) }, transports: ['websocket'] });
    s.on('connect', () => ws.connected++);
    s.onAny((event, payload) => {
      ws.events++;
      if (event === 'message.status_updated') ws.statusEvents++;
      if (payload?.locationId && payload.locationId !== loc) ws.leaks++;
      // Realtime latency: webhook sent -> agent screen sees the message (first socket only).
      if (event === 'message.created' && payload.direction === 'inbound' && !seenCreated.has(payload.providerMessageId)) {
        const rec = inbound.get(payload.providerMessageId);
        if (rec && !rec.retried) { // re-delivered ones would measure the retry delay, not realtime
          seenCreated.add(payload.providerMessageId);
          wsDelivery.push(performance.now() - rec.t0);
        }
      }
    });
    sockets.push(s);
  }
}
await sleep(1000);

// ---------- run ----------
const queue = new Queue('outbound-send', { connection: createRedis() });
const backlog = async () => {
  const c = await queue.getJobCounts('waiting', 'active', 'delayed');
  return (c.waiting ?? 0) + (c.active ?? 0) + (c.delayed ?? 0);
};
let peakBacklog = 0;
const bufferedTotal = async () => (await sql<{ n: number }[]>`SELECT n_tup_ins::int AS n FROM pg_stat_user_tables WHERE relname = 'pending_status_events'`)[0]?.n ?? 0;
const bufferedAtStart = await bufferedTotal();
const ms = (n: number) => ` ${Math.round(n)}ms`;

console.log(`run ${runId}: ${locations.length} locations, ${sample.length} sampled conversations (${hot.length} hot), ${ws.connected} sockets`);
console.log(args.ramp ? `ramp from ${args.rate}/s, x1.5 every ${args.step}s` : `${args.rate} ops/s for ${args.duration}s`);

let rate = Number(args.rate);
const steps: { targetRate: number; achieved: number; summary: Summary; errorRate: number }[] = [];
const start = performance.now();
let last = start, budget = 0, stepStart = start, liveWs = 0, liveStatus = 0, liveShed = 0, stopReason = 'duration reached';
stats.take('live');
stats.take('step');

const ticker = setInterval(async () => {
  const w = stats.take('live');
  const [b, n] = await Promise.all([backlog(), bufferedTotal()]);
  peakBacklog = Math.max(peakBacklog, b);
  const t = Math.round((performance.now() - start) / 1000);
  console.log(`${String(t).padStart(4)}s | target ${rate} ops/s, ${w.count} req/s | p50${ms(w.p50)} p95${ms(w.p95)} p99${ms(w.p99)} | err ${w.errors} (shed ${counters.shed - liveShed}) | inflight ${inflight.size} | send queue ${b} | early callbacks buffered ${n - bufferedAtStart} | ws ${ws.events - liveWs} ev/s (status ${ws.statusEvents - liveStatus}/s)`);
  liveWs = ws.events; liveStatus = ws.statusEvents; liveShed = counters.shed;
}, 1000);

while (true) {
  await sleep(10);
  const now = performance.now();
  budget += (rate * (now - last)) / 1000;
  last = now;
  for (; budget >= 1; budget--) {
    if (inflight.size >= MAX_INFLIGHT) counters.skipped++;
    else ops[pickOp()]();
  }

  if (!args.ramp && now - start >= Number(args.duration) * 1000) break;
  if (args.ramp && now - stepStart >= Number(args.step) * 1000) {
    const summary = stats.take('step');
    const secs = (now - stepStart) / 1000;
    const achieved = Math.round(summary.count / secs);
    const errorRate = summary.errors / Math.max(1, summary.count);
    steps.push({ targetRate: rate, achieved, summary, errorRate });
    console.log(`  step ${rate}/s -> achieved ${achieved}/s, p95 ${summary.p95}ms, errors ${(errorRate * 100).toFixed(2)}%`);
    stepStart = now;
    if (summary.p95 > RAMP_LIMITS.p95Ms) { stopReason = `p95 ${summary.p95}ms > ${RAMP_LIMITS.p95Ms}ms at ${rate}/s`; break; }
    if (errorRate > RAMP_LIMITS.errorRate) { stopReason = `error rate ${(errorRate * 100).toFixed(1)}% at ${rate}/s`; break; }
    if (achieved < rate * RAMP_LIMITS.achieved) { stopReason = `only achieved ${achieved}/s of ${rate}/s`; break; }
    if (rate * 1.5 > Number(args['max-rate'])) { stopReason = 'max rate reached'; break; }
    rate = Math.round(rate * 1.5);
  }
}
const trafficSecs = (performance.now() - start) / 1000;
console.log(`\ntraffic stopped (${stopReason}). Draining...`);

// ---------- drain: in-flight requests, provider retries, send queue, status callbacks ----------
while (inflight.size) await Promise.all([...inflight]);
let providerRetries = 0;
for (let round = 0; round < 5; round++) { // a real provider retries webhooks we never acknowledged
  const unacked = [...inbound].filter(([, r]) => !r.acked).map(([pid]) => pid);
  if (!unacked.length) break;
  providerRetries += unacked.length;
  await sleep(1000); // retry after a pause (503s carry Retry-After)
  for (const pid of unacked) inbound.get(pid)!.retried = true;
  for (let i = 0; i < unacked.length; i += 200) await Promise.all(unacked.slice(i, i + 200).map(deliver)); // batches, not a storm
}
const drainStart = Date.now();
while ((await backlog()) > 0 && Date.now() - drainStart < 120_000) await sleep(500);

interface Out { id: string; status: string; providerMessageId: string | null; attempts: number }
const loadOutbound = () => sql<Out[]>`
  SELECT id, status, provider_message_id, attempts FROM messages WHERE id = ANY(${outboundIds}::uuid[])`;
const expectedStatus = (m: Out) => (m.providerMessageId ? callbackPlan(m.providerMessageId).at(-1)! : 'failed');
let outbound = await loadOutbound();
while (outbound.some((m) => m.status !== expectedStatus(m)) && Date.now() - drainStart < 120_000) { // callbacks still landing
  await sleep(1000);
  outbound = await loadOutbound();
}
clearInterval(ticker);

// ---------- verify against the database ----------
const checks: { name: string; pass: boolean; detail: string }[] = [];
const check = (name: string, pass: boolean, detail: string) => checks.push({ name, pass, detail });

const [{ stored } = { stored: 0 }] = await sql<{ stored: number }[]>`
  SELECT count(*)::int AS stored FROM messages WHERE provider_message_id LIKE ${`sim_${runId}_%`}`;
check('Duplicate webhooks stored once', stored === inbound.size && counters.firstResponses === inbound.size,
  `${inbound.size} unique inbound, ${counters.duplicatesSent} duplicate deliveries -> ${stored} rows; ${counters.firstResponses} first / ${counters.duplicateResponses} duplicate responses`);

const hotRows = await sql<{ id: string; unreadCount: number }[]>`SELECT id, unread_count FROM conversations WHERE id = ANY(${[...hotIds]}::uuid[])`;
const hotWrong = hotRows.filter((r) => r.unreadCount !== hot.find((h) => h.id === r.id)!.unreadCount + (expectedNewUnread.get(r.id) ?? 0));
const hotInbound = hot.reduce((n, h) => n + (expectedNewUnread.get(h.id) ?? 0), 0);
check('Unread count exact under contention (hot conversations)', hotWrong.length === 0,
  `${hot.length} conversations took ${hotInbound} parallel inbound; ${hotWrong.length} with a wrong count`);

const phones = [...newContacts.values()].map((c) => c.phone);
const fresh = await sql<{ locationId: string; phone: string; contacts: number; conversations: number; unread: number }[]>`
  SELECT c.location_id, c.phone, count(DISTINCT c.id)::int AS contacts, count(DISTINCT cv.id)::int AS conversations, sum(cv.unread_count)::int AS unread
  FROM contacts c JOIN conversations cv ON cv.contact_id = c.id
  WHERE c.phone = ANY(${phones}::text[]) GROUP BY 1, 2`;
const freshWrong = [...newContacts].filter(([key, c]) => {
  const row = fresh.find((r) => r.locationId === c.locationId && r.phone === c.phone);
  return !row || row.contacts !== 1 || row.conversations !== 1 || row.unread !== expectedNewUnread.get(key);
});
check('New customers: 1 contact, 1 conversation, exact unread', freshWrong.length === 0,
  `${newContacts.size} new numbers, each sending 5 messages at once; ${freshWrong.length} wrong` +
  freshWrong.slice(0, 3).map(([key, c]) => {
    const row = fresh.find((r) => r.locationId === c.locationId && r.phone === c.phone);
    return `\n          ${c.phone}@${c.locationId}: expected 1/1/unread ${expectedNewUnread.get(key)}, got ${row ? `${row.contacts} contacts/${row.conversations} conversations/unread ${row.unread}` : 'no contact'}`;
  }).join(''));

const statusWrong = outbound.filter((m) => m.status !== expectedStatus(m));
const rank = (s: string) => ['queued', 'sent', 'delivered', 'read', 'failed'].indexOf(s);
const ahead = statusWrong.filter((m) => rank(m.status) > rank(expectedStatus(m))).length; // impossible unless status logic is wrong
const exhausted = outbound.filter((m) => !m.providerMessageId);
check('Final status correct (never backwards, no callback lost)', statusWrong.length === 0 && outbound.length === outboundIds.length,
  `${outbound.length} outbound; ${statusWrong.length} wrong: ${ahead} ahead of their callbacks (status bug), ${statusWrong.length - ahead} behind (a callback never arrived: the provider gave up)`);
check('Failed sends retried to the limit', exhausted.every((m) => m.status === 'failed' && m.attempts === config.SEND_ATTEMPTS),
  `${exhausted.length} exhausted all ${config.SEND_ATTEMPTS} attempts`);

const [{ orphans } = { orphans: 0 }] = await sql<{ orphans: number }[]>`SELECT count(*)::int AS orphans FROM pending_status_events`;
await sleep(1500); // let Postgres flush table stats
const buffered = (await bufferedTotal()) - bufferedAtStart;
check('Early callbacks all applied (buffer drained)', orphans === 0, `${buffered} callbacks arrived before their message was saved and were buffered; ${orphans} left unapplied`);
check('No data leaks between locations', ws.leaks === 0 && counters.probeLeaks === 0,
  `${ws.events} socket events, ${ws.leaks} to the wrong location; ${counters.probes} cross-location API probes, ${counters.probeLeaks} not 404`);
const byOp = stats.byOp();
const countCodes = (match: (c: string) => boolean) =>
  Object.values(byOp).reduce((n, o) => n + Object.entries(o.codes).filter(([c]) => match(c)).reduce((m, [, k]) => m + k, 0), 0);
const serverErrors = countCodes((c) => Number(c) >= 500 && c !== '503'); // 503 = deliberate load shedding
const connectionErrors = countCodes((c) => Number.isNaN(Number(c)));
check('No server errors (5xx other than 503 load shedding)', serverErrors === 0,
  `${serverErrors} server errors; ${counters.shed} shed with 503 (inbound ones re-delivered by provider retries)`);

// ---------- quiet latency at full data size ----------
const [biggest] = await sql<{ conversationId: string; locationId: string; n: number }[]>`
  SELECT conversation_id, location_id, count(*)::int AS n FROM messages GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 1`;
const loc0 = locations[0]!, tok0 = tokens.get(loc0);
const quietTargets: [string, string, string | undefined][] = [
  ['inbox first page', `/locations/${loc0}/conversations?limit=20`, tok0],
  ['inbox status=open', `/locations/${loc0}/conversations?limit=20&status=open`, tok0],
  [`thread latest (${biggest!.n} msgs)`, `/conversations/${biggest!.conversationId}/messages?limit=50`, tokens.get(biggest!.locationId)],
  ['search "invoice"', `/locations/${loc0}/messages/search?q=invoice&limit=20`, tok0],
];
const quiet: Record<string, Summary> = {};
for (const [name, path, token] of quietTargets) {
  const lat: number[] = [];
  for (let i = 0; i < 30; i++) {
    const t = performance.now();
    await fetch(BASE + path, { headers: { authorization: `Bearer ${token}` } }).then((r) => r.arrayBuffer());
    lat.push(performance.now() - t);
  }
  quiet[name] = summarize(lat.slice(5), 0); // drop warm-up
}
const [size] = await sql`
  SELECT (SELECT count(*)::int FROM contacts) AS contacts, (SELECT count(*)::int FROM conversations) AS conversations,
         (SELECT count(*)::int FROM messages) AS messages, pg_size_pretty(pg_database_size(current_database())) AS db_size`;

// ---------- report ----------
const total = stats.total();
const finalStatuses = Object.groupBy(outbound, (m) => m.status);
const attempts = Object.groupBy(outbound, (m) => String(m.attempts));
const count = (g: Partial<Record<string, unknown[]>>) => Object.fromEntries(Object.entries(g).map(([k, v]) => [k, v!.length]));
const report = {
  runId, at: new Date().toISOString(), mode: args.ramp ? 'ramp' : 'fixed', stopReason,
  traffic: { seconds: Math.round(trafficSecs), requests: total.count, avgRate: Math.round(total.count / trafficSecs), skippedAtInflightCap: counters.skipped, loadShed503: counters.shed, providerRetries, connectionErrors, connectionErrorReasons: errorSamples },
  latency: total, byOperation: byOp, rampSteps: steps,
  realtime: { sockets: sockets.length, events: ws.events, statusEvents: ws.statusEvents, webhookToScreen: summarize(wsDelivery, 0) },
  outbound: { total: outbound.length, finalStatus: count(finalStatuses), attempts: count(attempts), peakSendQueue: peakBacklog },
  quietLatencyAtFullSize: quiet, dataSize: size, checks,
};

const line = (s = '') => console.log(s);
line(`\n================ SIMULATION REPORT (${runId}) ================`);
line(`traffic   ${report.traffic.requests.toLocaleString()} requests in ${report.traffic.seconds}s = ${report.traffic.avgRate}/s avg; p50 ${total.p50}ms p95 ${total.p95}ms p99 ${total.p99}ms max ${total.max}ms`);
if (steps.length) {
  line('\nramp');
  for (const s of steps) line(`  ${String(s.targetRate).padStart(6)}/s target -> ${String(s.achieved).padStart(6)}/s achieved | p95 ${s.summary.p95}ms | errors ${(s.errorRate * 100).toFixed(2)}%`);
  const ok = steps.filter((s) => s.summary.p95 <= RAMP_LIMITS.p95Ms && s.errorRate <= RAMP_LIMITS.errorRate && s.achieved >= s.targetRate * RAMP_LIMITS.achieved);
  line(`  max sustained: ${ok.at(-1)?.achieved ?? 0}/s (stopped: ${stopReason})`);
}
line('\nper operation                    count   errors   p50ms   p95ms   p99ms   maxms');
for (const [op, o] of Object.entries(byOp)) line(`  ${op.padEnd(26)} ${[o.count, o.errors, o.p50, o.p95, o.p99, o.max].map((v) => String(v).padStart(7)).join(' ')}`);
line(`\nrealtime  ${ws.events.toLocaleString()} events to ${sockets.length} sockets; webhook -> agent screen p50 ${report.realtime.webhookToScreen.p50}ms p95 ${report.realtime.webhookToScreen.p95}ms`);
line(`outbound  ${outbound.length} sent; final ${JSON.stringify(report.outbound.finalStatus)}; attempts ${JSON.stringify(report.outbound.attempts)}; peak queue ${peakBacklog}`);
line(`\nquiet latency at full size (${size!.messages.toLocaleString()} messages, ${size!.dbSize}):`);
for (const [name, s] of Object.entries(quiet)) line(`  ${name.padEnd(30)} p50 ${s.p50}ms  p95 ${s.p95}ms`);
if (connectionErrors) line(`\nconnection errors: ${connectionErrors} (${Object.entries(errorSamples).map(([c, m]) => `${c}: ${m}`).join('; ')}). At overload the OS's pending-connection queue (macOS somaxconn=128) overflows before Node sees the request; inbound ones were re-delivered.`);
line('\nchecks');
for (const c of checks) line(`  ${c.pass ? 'PASS' : 'FAIL'}  ${c.name}\n        ${c.detail}`);

mkdirSync('sim-results', { recursive: true });
const file = `sim-results/${report.at.replaceAll(':', '-').slice(0, 19)}-${report.mode}.json`;
writeFileSync(file, JSON.stringify(report, null, 2));
line(`\nfull report: ${file}`);

for (const s of sockets) s.close();
await queue.close();
await Promise.all([sql.end(), redis.quit()]);
process.exit(checks.every((c) => c.pass) ? 0 : 1);
