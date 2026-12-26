// Failure mode 4: last-slot race, measured over real HTTP against the running inventory-service.
//
//   make load-last-slot-race          runs this twice: naive, then fixed (restarts inventory between)
//   k6 run -e MODE=fixed loadtest/last-slot-race.js     run once against whatever is running
//
// Two scenarios:
//   last_seat  200 VUs fire ONE hold each at a capacity-1 slot, at the same moment.
//   sustained  100 VUs hold seats on a big slot for 20 s: throughput and latency under load.
//
// "extra seats" = available + activeHolds - capacity. Seats handed out that do not exist.
// Must be 0. The naive code writes stale absolute values, so under load it loses decrements
// and sells far more seats than the slot has.

import http from 'k6/http';
import { check } from 'k6';
import { Counter, Gauge } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8081';
const MODE = __ENV.MODE || 'unknown';
const SUSTAINED_CAPACITY = 100000;
const JSON_HEADERS = { headers: { 'Content-Type': 'application/json' } };

const held = new Counter('holds_won');
const rejected = new Counter('holds_rejected_no_slot');
const unexpected = new Counter('holds_unexpected_status');
const lastSeatWinners = new Gauge('last_seat_winners');
const lastSeatExtra = new Gauge('last_seat_extra_seats');
const sustainedExtra = new Gauge('sustained_extra_seats');

export const options = {
    scenarios: {
        last_seat: { executor: 'per-vu-iterations', vus: 200, iterations: 1, maxDuration: '30s', exec: 'lastSeat' },
        sustained: { executor: 'constant-vus', vus: 100, duration: '20s', startTime: '10s', exec: 'sustained' },
    },
    // Thresholds that always pass: they exist only so k6 reports these per-scenario numbers.
    thresholds: {
        'http_req_duration{scenario:last_seat}': ['max>=0'],
        'http_req_duration{scenario:sustained}': ['max>=0'],
        'http_reqs{scenario:sustained}': ['count>=0'],
    },
    summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

function createSlot(capacity) {
    const res = http.post(`${BASE_URL}/slots`, JSON.stringify({ capacity }), JSON_HEADERS);
    if (res.status !== 201) {
        throw new Error(`could not create slot: HTTP ${res.status} ${res.body}`);
    }
    return res.json('id');
}

export function setup() {
    return { lastSeatSlot: createSlot(1), sustainedSlot: createSlot(SUSTAINED_CAPACITY) };
}

function hold(slotId) {
    const res = http.post(`${BASE_URL}/slots/${slotId}/hold`,
        JSON.stringify({ reservationId: crypto.randomUUID() }), JSON_HEADERS);
    if (res.status === 200) held.add(1);
    else if (res.status === 409) rejected.add(1);
    else unexpected.add(1);
    check(res, { 'status is 200 or 409': (r) => r.status === 200 || r.status === 409 });
}

export function lastSeat(data) {
    hold(data.lastSeatSlot);
}

export function sustained(data) {
    hold(data.sustainedSlot);
}

function extraSeats(slotId) {
    const slot = http.get(`${BASE_URL}/slots/${slotId}`).json();
    return { slot, extra: slot.available + slot.activeHolds - slot.capacity };
}

export function teardown(data) {
    const last = extraSeats(data.lastSeatSlot);
    const sus = extraSeats(data.sustainedSlot);
    lastSeatWinners.add(last.slot.activeHolds);
    lastSeatExtra.add(last.extra);
    sustainedExtra.add(sus.extra);
    console.log(`[${MODE}] last_seat slot: ${JSON.stringify(last.slot)}`);
    console.log(`[${MODE}] sustained slot: ${JSON.stringify(sus.slot)}`);
}

function metric(data, name, stat) {
    const m = data.metrics[name];
    return m && m.values[stat] !== undefined ? m.values[stat] : NaN;
}

export function handleSummary(data) {
    const f = (n) => (Number.isFinite(n) ? n.toFixed(1) : 'n/a');
    const sustainedRequests = metric(data, 'http_reqs{scenario:sustained}', 'count');
    const lines = [
        '',
        `=== k6 last-slot race, MODE=${MODE} ===`,
        `last_seat  (capacity 1, 200 concurrent): winners=${metric(data, 'last_seat_winners', 'value')}`
            + `  extra seats=${metric(data, 'last_seat_extra_seats', 'value')}`
            + `  p95=${f(metric(data, 'http_req_duration{scenario:last_seat}', 'p(95)'))} ms`,
        `sustained  (100 VUs, 20 s):              extra seats=${metric(data, 'sustained_extra_seats', 'value')}`
            + `  throughput=${f(sustainedRequests / 20)} req/s`
            + `  p50=${f(metric(data, 'http_req_duration{scenario:sustained}', 'p(50)'))} ms`
            + `  p95=${f(metric(data, 'http_req_duration{scenario:sustained}', 'p(95)'))} ms`
            + `  p99=${f(metric(data, 'http_req_duration{scenario:sustained}', 'p(99)'))} ms`,
        `unexpected statuses (not 200/409): ${metric(data, 'holds_unexpected_status', 'count') || 0}`,
        '',
    ];
    const text = lines.join('\n');
    // Committed evidence (CLAUDE.md: results/ holds markdown or CSV from real runs).
    const record = `# k6 last-slot race, MODE=${MODE}\n\nRun at: ${new Date().toISOString()}\n\n\`\`\`${text}\`\`\`\n`;
    return {
        stdout: text,
        [`loadtest/results/last-slot-race-${MODE}.md`]: record,
    };
}
