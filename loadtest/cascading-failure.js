// Failure mode 8: cascading failure, measured through the gateway of the running stack.
//
//   make demo-cascading-failure       runs this twice: naive, then fixed (restarts the stack between)
//   k6 run -e MODE=fixed loadtest/cascading-failure.js     run once against whatever is running
//
// 75 s of steady traffic through the gateway, as three demo users:
//   reserve   50 POST /reservations per second (reservation asks inventory for availability first)
//   read      20 GET /slots/{id} per second (never touches reservation: does the failure reach it?)
// Chaos: at 15 s inventory's availability endpoint gets 5000 ms slower; at 45 s it is healed.
// Each request is counted in the phase in which it STARTED: before (0-15 s), during (15-45 s),
// after (45-75 s). A request fails if it does not get its expected status within 10 s.
// "Slow" = answered, but after more than 2 s: too slow for a person waiting on a page.
// A sampler reads reservation's circuit breaker state once a second and logs every change.

import http from 'k6/http';
import encoding from 'k6/encoding';
import { Counter, Rate, Trend } from 'k6/metrics';

const GATEWAY = __ENV.GATEWAY || 'http://localhost:8080';
const INVENTORY = __ENV.INVENTORY || 'http://localhost:8081';
const RESERVATION = __ENV.RESERVATION || 'http://localhost:8082';
const MODE = __ENV.MODE || 'unknown';
const CHAOS_AT_S = 15;
const HEAL_AT_S = 45;
const DURATION_S = 75;
const LATENCY_MS = 5000;
const USERS = [['alice', 'alice-demo-password'], ['bob', 'bob-demo-password'], ['carol', 'carol-demo-password']];
const PHASES = ['before', 'during', 'after'];
const KINDS = { reserve: 202, read: 200 };
const SLOW_MS = 2000;

const metrics = {};
for (const kind of Object.keys(KINDS)) {
    for (const phase of PHASES) {
        metrics[`${kind}_${phase}`] = {
            latency: new Trend(`lat_${kind}_${phase}`, true),
            failed: new Rate(`failed_${kind}_${phase}`),
            slow: new Rate(`slow_${kind}_${phase}`),
            count: new Counter(`count_${kind}_${phase}`),
        };
    }
}

export const options = {
    scenarios: {
        reserve: { executor: 'constant-arrival-rate', rate: 50, timeUnit: '1s', duration: `${DURATION_S}s`,
            preAllocatedVUs: 100, maxVUs: 1500, exec: 'reserve' },
        read: { executor: 'constant-arrival-rate', rate: 20, timeUnit: '1s', duration: `${DURATION_S}s`,
            preAllocatedVUs: 50, maxVUs: 600, exec: 'readSlot' },
        chaos_on: { executor: 'per-vu-iterations', vus: 1, iterations: 1, startTime: `${CHAOS_AT_S}s`, exec: 'chaosOn' },
        chaos_off: { executor: 'per-vu-iterations', vus: 1, iterations: 1, startTime: `${HEAL_AT_S}s`, exec: 'chaosOff' },
        // One VU, so one 'last state' variable: every change is logged exactly once. Sampling once a
        // second can miss a short HALF_OPEN (it lasts only as long as the 3 trial calls).
        breaker: { executor: 'constant-arrival-rate', rate: 1, timeUnit: '1s', duration: `${DURATION_S}s`,
            preAllocatedVUs: 1, maxVUs: 1, exec: 'pollBreaker' },
    },
    summaryTrendStats: ['p(50)', 'p(99)', 'max'],
};

function setLatency(ms) {
    const res = http.put(`${INVENTORY}/internal/chaos/availability-latency`, JSON.stringify({ ms }),
        { headers: { 'Content-Type': 'application/json' } });
    if (res.status !== 200) throw new Error(`chaos switch: HTTP ${res.status}`);
}

export function setup() {
    setLatency(0);
    const users = USERS.map(([username, password]) => {
        const res = http.post(`${GATEWAY}/auth/login`, JSON.stringify({ username, password }),
            { headers: { 'Content-Type': 'application/json' } });
        if (res.status !== 200) throw new Error(`login ${username}: HTTP ${res.status}`);
        const token = res.json('accessToken');
        const userId = JSON.parse(encoding.b64decode(token.split('.')[1], 'rawurl', 's')).sub;
        return { token, userId };
    });
    const slot = http.post(`${GATEWAY}/slots`, JSON.stringify({ capacity: 100000 }), {
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${users[0].token}` } });
    if (slot.status !== 201) throw new Error(`create slot: HTTP ${slot.status}`);
    return { users, slotId: slot.json('id'), start: Date.now() };
}

function phaseAt(start) {
    const s = (Date.now() - start) / 1000;
    return s < CHAOS_AT_S ? 'before' : s < HEAL_AT_S ? 'during' : 'after';
}

function record(kind, phase, res) {
    const m = metrics[`${kind}_${phase}`];
    m.count.add(1);
    m.failed.add(res.status !== KINDS[kind]);
    m.slow.add(res.status === KINDS[kind] && res.timings.duration > SLOW_MS);
    m.latency.add(res.timings.duration);
}

export function reserve(data) {
    const phase = phaseAt(data.start);
    const user = data.users[Math.floor(Math.random() * data.users.length)];
    const res = http.post(`${GATEWAY}/reservations`,
        JSON.stringify({ userId: user.userId, slotId: data.slotId, amountCents: 2500 }), {
            headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${user.token}`,
                'Idempotency-Key': `cascade-${crypto.randomUUID()}` },
            timeout: '10s',
        });
    record('reserve', phase, res);
}

export function readSlot(data) {
    const phase = phaseAt(data.start);
    const user = data.users[Math.floor(Math.random() * data.users.length)];
    const res = http.get(`${GATEWAY}/slots/${data.slotId}`,
        { headers: { Authorization: `Bearer ${user.token}` }, timeout: '10s' });
    record('read', phase, res);
}

export function chaosOn() {
    setLatency(LATENCY_MS);
    console.log(`t=${CHAOS_AT_S}s chaos ON: inventory availability +${LATENCY_MS} ms`);
}

export function chaosOff() {
    setLatency(0);
    console.log(`t=${HEAL_AT_S}s chaos OFF: inventory healed`);
}

let lastBreakerState = null;

export function pollBreaker(data) {
    let state = 'n/a (naive: no breaker)';
    for (const s of ['closed', 'open', 'half_open']) {
        const res = http.get(`${RESERVATION}/actuator/metrics/resilience4j.circuitbreaker.state?tag=state:${s}`,
            { timeout: '2s', tags: { name: 'breaker-poll' } });
        if (res.status === 200 && res.json('measurements.0.value') === 1) {
            state = s.toUpperCase();
            break;
        }
        if (res.status === 0) {
            state = 'unreachable';
            break;
        }
    }
    if (state !== lastBreakerState) {
        console.log(`t=${Math.round((Date.now() - data.start) / 1000)}s breaker ${state}`);
        lastBreakerState = state;
    }
}

function value(data, name, stat) {
    const m = data.metrics[name];
    return m ? m.values[stat] : undefined;
}

function fmt(n, digits = 0) {
    return n === undefined ? '-' : n.toFixed(digits);
}

export function handleSummary(data) {
    const rows = [];
    for (const kind of Object.keys(KINDS)) {
        for (const phase of PHASES) {
            const count = value(data, `count_${kind}_${phase}`, 'count') || 0;
            const failed = value(data, `failed_${kind}_${phase}`, 'rate');
            const slow = value(data, `slow_${kind}_${phase}`, 'rate');
            rows.push(`| ${kind === 'reserve' ? 'POST /reservations' : 'GET /slots/{id}'} | ${phase} | ${count} | `
                + `${failed === undefined ? '-' : fmt(failed * 100, 1) + '%'} | `
                + `${slow === undefined ? '-' : fmt(slow * 100, 1) + '%'} | `
                + `${fmt(value(data, `lat_${kind}_${phase}`, 'p(50)'))} | ${fmt(value(data, `lat_${kind}_${phase}`, 'p(99)'))} | `
                + `${fmt(value(data, `lat_${kind}_${phase}`, 'max'))} |`);
        }
    }
    const md = [
        `# Cascading failure (failure mode 8): ${MODE}`,
        '',
        `${new Date().toISOString()}. Through the gateway: 50 POST /reservations/s + 20 GET /slots/{id}/s for ${DURATION_S} s.`,
        `Inventory's availability endpoint +${LATENCY_MS} ms from ${CHAOS_AT_S} s to ${HEAL_AT_S} s. Failed = not 202/200 within 10 s. Slow = answered after more than 2 s.`,
        '',
        '| Request | Phase | Requests | Failed | Slow (>2 s) | p50 ms | p99 ms | max ms |',
        '|---|---|---|---|---|---|---|---|',
        ...rows,
        '',
    ].join('\n');
    return { stdout: `\n${md}\n`, [`loadtest/results/cascading-failure-${MODE}.md`]: md };
}
