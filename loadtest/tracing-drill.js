// Failure mode 9: the tracing drill, against the running stack (Phase 6).
//
//   make demo-tracing-drill        restarts payment-service with LATENCY_MS=2000, then runs this
//   k6 run loadtest/tracing-drill.js     run once against whatever is running
//   k6 run -e LABEL=baseline -e OUT=loadtest/results/tracing-drill-baseline.md loadtest/tracing-drill.js
//                                  the same after make demo-tracing-drill-reset (no latency), to compare
//
// What it does:
//   1. Sends RESERVATIONS reservations through the gateway, one per second, and keeps the trace id
//      the gateway returns in each response's traceparent header.
//   2. Waits until each reservation reaches a final status.
//   3. Asks Tempo (through Grafana's API, the same data the UI shows) for each trace and finds the
//      slow span: the span that is slow by itself, not because something inside it is slow
//      (largest "self time" = its duration minus the time covered by its child spans).
//   4. Prints where to look in Grafana, so a person can do the same by hand and time it.
//
// The automated part proves the data is there and points at the right span. The human drill
// ("find it using only Grafana, in under 60 s") is timed by a person: docs/results/tracing-drill.md.

import http from 'k6/http';
import encoding from 'k6/encoding';
import { sleep } from 'k6';

const GATEWAY = __ENV.GATEWAY || 'http://localhost:8080';
const GRAFANA = __ENV.GRAFANA || 'http://localhost:3000';
const RESERVATIONS = Number(__ENV.RESERVATIONS || 5);
const LABEL = __ENV.LABEL || 'payment-service LATENCY_MS=2000';
const OUT = __ENV.OUT || 'loadtest/results/tracing-drill.md';
const FINAL = ['CONFIRMED', 'REJECTED_NO_SLOT', 'CANCELLED', 'COMPENSATION_FAILED', 'EXPIRED'];
const JSON_HEADERS = { 'Content-Type': 'application/json' };

export const options = {
    setupTimeout: '300s',
    iterations: 1,
    vus: 1,
};

export function setup() {
    const login = http.post(`${GATEWAY}/auth/login`,
        JSON.stringify({ username: 'alice', password: 'alice-demo-password' }), { headers: JSON_HEADERS });
    if (login.status !== 200) throw new Error(`login: HTTP ${login.status}`);
    const auth = { ...JSON_HEADERS, Authorization: `Bearer ${login.json('accessToken')}` };
    const userId = JSON.parse(encoding.b64decode(login.json('accessToken').split('.')[1], 'rawurl', 's')).sub;

    const slot = http.post(`${GATEWAY}/slots`, JSON.stringify({ capacity: 1000 }), { headers: auth });
    if (slot.status !== 201) throw new Error(`create slot: HTTP ${slot.status}`);

    const sent = [];
    for (let i = 0; i < RESERVATIONS; i++) {
        const res = http.post(`${GATEWAY}/reservations`,
            JSON.stringify({ userId, slotId: slot.json('id'), amountCents: 2500 }),
            { headers: { ...auth, 'Idempotency-Key': `drill-${Date.now()}-${i}` } });
        if (res.status !== 202) throw new Error(`reserve: HTTP ${res.status} ${res.body}`);
        sent.push({ id: res.json('id'), traceId: res.headers['Traceparent'].split('-')[1] });
        sleep(1);
    }

    for (const r of sent) {
        const deadline = Date.now() + 60000;
        while (Date.now() < deadline) {
            const status = http.get(`${GATEWAY}/reservations/${r.id}`, { headers: auth }).json('status');
            if (FINAL.includes(status)) {
                r.status = status;
                break;
            }
            sleep(0.2);
        }
    }

    for (const r of sent) {
        r.slowest = slowestSpan(r.traceId);
    }
    return { sent };
}

export default function () {
    // All the work is in setup(), so handleSummary can print its result.
}

/**
 * Polls Tempo until the whole trace is in, then ranks spans by self time. Each service sends its
 * spans in batches every few seconds, so a trace fills in over time: it counts as complete when
 * the last hop (notification-service) is there and the span count did not change between two
 * polls 3 s apart.
 */
function slowestSpan(traceId) {
    const deadline = Date.now() + 90000;
    let spans = [];
    let previousCount = -1;
    while (Date.now() < deadline) {
        const res = http.get(`${GRAFANA}/api/datasources/proxy/uid/tempo/api/traces/${traceId}`);
        if (res.status === 200) {
            spans = flatten(res.json());
            const hasLastHop = spans.some((s) => s.service === 'notification-service');
            if (hasLastHop && spans.length === previousCount) break;
            previousCount = spans.length;
        }
        sleep(3);
    }
    if (spans.length === 0) return null;
    for (const span of spans) {
        const children = spans.filter((c) => c.parentId === span.id);
        span.selfMs = span.durationMs - coveredMs(children);
    }
    // The saga's whole duration: first span start (gateway) to last span end (last consumer).
    const traceStart = Math.min(...spans.map((s) => s.start));
    const traceMs = Math.max(...spans.map((s) => s.end)) - traceStart;
    // When the saga was decided: the end of reservation-service's last span (it writes the final
    // status). Later spans are consumers reading the final event, possibly after a queue.
    const decidedMs = Math.max(...spans.filter((s) => s.service === 'reservation-service').map((s) => s.end)) - traceStart;
    spans.sort((a, b) => b.selfMs - a.selfMs);
    const top = spans[0];
    return { service: top.service, name: top.name, durationMs: top.durationMs, selfMs: top.selfMs, traceMs, decidedMs,
        spanCount: spans.length, services: [...new Set(spans.map((s) => s.service))].sort() };
}

function flatten(trace) {
    const spans = [];
    for (const batch of trace.batches || []) {
        const nameAttr = batch.resource.attributes.find((a) => a.key === 'service.name');
        const service = nameAttr ? nameAttr.value.stringValue : '?';
        for (const scope of batch.scopeSpans || []) {
            for (const s of scope.spans) {
                const start = Number(s.startTimeUnixNano) / 1e6;
                const end = Number(s.endTimeUnixNano) / 1e6;
                spans.push({ id: s.spanId, parentId: s.parentSpanId, service, name: s.name,
                    start, end, durationMs: end - start });
            }
        }
    }
    return spans;
}

/** Total time covered by the children (overlaps counted once). */
function coveredMs(children) {
    const sorted = children.map((c) => [c.start, c.end]).sort((a, b) => a[0] - b[0]);
    let total = 0;
    let [curStart, curEnd] = [null, null];
    for (const [s, e] of sorted) {
        if (curEnd === null || s > curEnd) {
            if (curEnd !== null) total += curEnd - curStart;
            [curStart, curEnd] = [s, e];
        } else {
            curEnd = Math.max(curEnd, e);
        }
    }
    if (curEnd !== null) total += curEnd - curStart;
    return total;
}

function exploreLink(traceId) {
    const panes = { a: { datasource: 'tempo', queries: [{ refId: 'A', datasource: { type: 'tempo', uid: 'tempo' },
        queryType: 'traceql', query: traceId }], range: { from: 'now-1h', to: 'now' } } };
    return `${GRAFANA}/explore?schemaVersion=1&panes=${encodeURIComponent(JSON.stringify(panes))}`;
}

function fmt(n) {
    return n === undefined || n === null ? '-' : Math.round(n).toString();
}

export function handleSummary(data) {
    const sent = (data.setup_data && data.setup_data.sent) || [];
    const rows = sent.map((r, i) => `| ${i + 1} | \`${r.traceId}\` | ${r.status || 'not final in 60 s'} | `
        + `${r.slowest ? fmt(r.slowest.decidedMs) : '-'} | ${r.slowest ? fmt(r.slowest.traceMs) : '-'} | ${r.slowest ? `${r.slowest.service} / ${r.slowest.name}` : 'trace not found'} | `
        + `${r.slowest ? fmt(r.slowest.selfMs) : '-'} | ${r.slowest ? r.slowest.spanCount : '-'} | `
        + `${r.slowest ? r.slowest.services.length : '-'} |`);
    const md = [
        `# Tracing drill (failure mode 9): automated check, ${LABEL}`,
        '',
        `${new Date().toISOString()}. ${sent.length} reservations through the gateway, one per second. `
            + 'Read from Tempo. Decided after = gateway start to the end of reservation-service\'s last span (final status written). '
            + 'Trace duration = to the last span of any service. '
            + 'Slowest span = largest self time (its duration minus time covered by its child spans).',
        '',
        '| # | Trace id | Final status | Decided after ms | Trace duration ms | Slowest span (service / name) | Self time ms | Spans | Services |',
        '|---|---|---|---|---|---|---|---|---|',
        ...rows,
        '',
    ].join('\n');
    const first = sent[0];
    const guide = [
        '',
        'Now find it by hand, using only Grafana (start a timer):',
        `  1. Open ${GRAFANA}/d/rp-saga-overview  (Dashboards > Reservation Platform > saga overview)`,
        '  2. Row "Payment provider": the p99 panel shows payment is slow (about 2000 ms).',
        '  3. The table next to it lists the slow payment.provider.charge spans: click a Trace ID.',
        '  4. In the trace view, the long bar is payment-service / payment.provider.charge. Stop the timer.',
        first ? `  Or open one trace directly: ${exploreLink(first.traceId)}` : '',
        '',
        'Write the time and screenshots into docs/results/tracing-drill.md.',
        'When done: make demo-tracing-drill-reset (payment-service back to LATENCY_MS=0).',
        '',
    ].join('\n');
    return { stdout: `\n${md}${guide}`, [OUT]: md };
}
