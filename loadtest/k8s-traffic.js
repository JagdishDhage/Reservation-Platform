// Phase 7: steady traffic through the gateway of the k3d cluster, for the two Kubernetes demos.
//
//   make demo-rolling-update   naive and fixed manifests, all request-path Deployments rolled mid-run
//   make demo-pod-kill         a reservation-service pod and the payment-service pod force-killed mid-run
//
// The Java runner (gateway/src/test/java/.../k8s/) starts this script, runs kubectl at fixed
// times, and reads the lines this script logs (k6 --log-format raw prints console.log as is):
//   SLOT <id>                  the slot every reservation is for (setup finished, traffic starts)
//   ACCEPTED <id> <username>   a POST /reservations answered 202 (only its owner may read it back)
//   FAILED <t> <kind> <status> a request that failed; t = seconds since traffic started,
//                              status 0 = no HTTP answer (connection refused, reset or timeout)
//   RETRY_OK <t>               (RETRY=1) the retry with the same Idempotency-Key got a 202
// The runner then follows every accepted reservation to its final status.
//
// Env: NAME (results file name), MODE (label), DURATION_S, RATE (reservations per second),
//      RETRY (1 = retry a failed POST once after 1 s, same Idempotency-Key), GATEWAY.

import http from 'k6/http';
import { sleep } from 'k6';
import encoding from 'k6/encoding';
import { Counter, Trend } from 'k6/metrics';

const GATEWAY = __ENV.GATEWAY || 'http://localhost:8080';
const NAME = __ENV.NAME || 'k8s-traffic';
const MODE = __ENV.MODE || 'run';
const DURATION_S = Number(__ENV.DURATION_S || 120);
const RATE = Number(__ENV.RATE || 20);
const RETRY = __ENV.RETRY === '1';
const USERS = [['alice', 'alice-demo-password'], ['bob', 'bob-demo-password'], ['carol', 'carol-demo-password']];

const requests = { reserve: new Counter('requests_reserve'), read: new Counter('requests_read') };
const failed = { reserve: new Counter('failed_reserve'), read: new Counter('failed_read') };
const latency = { reserve: new Trend('latency_reserve', true), read: new Trend('latency_read', true) };
const accepted = new Counter('accepted');
const retryOk = new Counter('retry_ok');
const failedAfterRetry = new Counter('failed_after_retry');

export const options = {
    // Setup logs in and creates the slot; give it time if the gateway was just rolled.
    setupTimeout: '180s',
    scenarios: {
        reserve: { executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: `${DURATION_S}s`,
            preAllocatedVUs: 50, maxVUs: 400, exec: 'reserve' },
        read: { executor: 'constant-arrival-rate', rate: 10, timeUnit: '1s', duration: `${DURATION_S}s`,
            preAllocatedVUs: 20, maxVUs: 200, exec: 'readSlot' },
    },
    summaryTrendStats: ['p(50)', 'p(99)', 'max'],
};

// Setup calls are retried for up to 2 minutes: with the naive manifests (no readiness probe)
// Kubernetes reports a Deployment as rolled out before Spring even listens on its port.
function untilStatus(what, expected, call) {
    const deadline = Date.now() + 120000;
    for (;;) {
        const res = call();
        if (res.status === expected) return res;
        // A 4xx is a bug in the request, not a pod still starting: retrying will not help.
        const startingUp = res.status === 0 || res.status >= 500;
        if (!startingUp || Date.now() > deadline) throw new Error(`${what}: HTTP ${res.status}`);
        console.log(`waiting: ${what} answered HTTP ${res.status} (0 = no answer), retrying in 1 s`);
        sleep(1);
    }
}

export function setup() {
    const users = USERS.map(([username, password]) => {
        const res = untilStatus(`login ${username}`, 200, () => http.post(`${GATEWAY}/auth/login`,
            JSON.stringify({ username, password }), { headers: { 'Content-Type': 'application/json' } }));
        const token = res.json('accessToken');
        const userId = JSON.parse(encoding.b64decode(token.split('.')[1], 'rawurl', 's')).sub;
        return { username, token, userId };
    });
    // The largest slot inventory accepts; far more than one run reserves, so none is rejected.
    const slot = untilStatus('create slot', 201, () => http.post(`${GATEWAY}/slots`, JSON.stringify({ capacity: 100000 }), {
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${users[0].token}` } }));
    const slotId = slot.json('id');
    // One reservation end to end through gateway -> reservation -> inventory, so the measured
    // traffic starts only when the whole request path answers. Not counted in the request totals.
    const warmUp = untilStatus('warm-up reservation', 202,
        () => post({ slotId }, users[0], `${NAME}-warmup-${crypto.randomUUID()}`));
    console.log(`SLOT ${slotId}`);
    // A real reservation like the others, so the runner follows it too.
    console.log(`ACCEPTED ${warmUp.json('id')} ${users[0].username}`);
    return { users, slotId, start: Date.now() };
}

function secondsSince(start) {
    return Math.floor((Date.now() - start) / 1000);
}

function post(data, user, key) {
    return http.post(`${GATEWAY}/reservations`,
        JSON.stringify({ userId: user.userId, slotId: data.slotId, amountCents: 2500 }), {
            headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${user.token}`,
                'Idempotency-Key': key },
            timeout: '10s',
        });
}

export function reserve(data) {
    const user = data.users[Math.floor(Math.random() * data.users.length)];
    const key = `${NAME}-${crypto.randomUUID()}`;
    const res = post(data, user, key);
    requests.reserve.add(1);
    latency.reserve.add(res.timings.duration);
    if (res.status === 202) {
        accepted.add(1);
        console.log(`ACCEPTED ${res.json('id')} ${user.username}`);
        return;
    }
    failed.reserve.add(1);
    console.log(`FAILED ${secondsSince(data.start)} reserve ${res.status}`);
    detail(res);
    if (!RETRY) return;
    // What a well-behaved client does: retry the SAME request with the SAME key. If the first
    // attempt was in fact stored before its pod died, the service answers with that reservation.
    sleep(1);
    const again = post(data, user, key);
    if (again.status === 202) {
        retryOk.add(1);
        accepted.add(1);
        console.log(`RETRY_OK ${secondsSince(data.start)}`);
        console.log(`ACCEPTED ${again.json('id')} ${user.username}`);
    } else {
        failedAfterRetry.add(1);
        console.log(`FAILED_AFTER_RETRY ${secondsSince(data.start)} reserve ${again.status}`);
    }
}

export function readSlot(data) {
    const user = data.users[Math.floor(Math.random() * data.users.length)];
    const res = http.get(`${GATEWAY}/slots/${data.slotId}`,
        { headers: { Authorization: `Bearer ${user.token}` }, timeout: '10s' });
    requests.read.add(1);
    latency.read.add(res.timings.duration);
    if (res.status !== 200) {
        failed.read.add(1);
        console.log(`FAILED ${secondsSince(data.start)} read ${res.status}`);
        detail(res);
    }
}

// What the failure looked like: the gateway's traceparent response header (find the trace in
// Tempo) and the start of the body. Printed by the runner as is.
function detail(res) {
    const body = (res.body || res.error || '').toString().replace(/\s+/g, ' ').slice(0, 300);
    console.log(`  detail: HTTP ${res.status}, traceparent ${res.headers.Traceparent || '-'}, ${body}`);
}

function metric(data, name, stat) {
    const m = data.metrics[name];
    return m ? m.values[stat] : 0;
}

export function handleSummary(data) {
    const row = (label, kind) => {
        const total = metric(data, `requests_${kind}`, 'count');
        const bad = metric(data, `failed_${kind}`, 'count');
        return `| ${label} | ${total} | ${bad} | ${total ? ((bad / total) * 100).toFixed(2) : '0.00'}% | `
            + `${metric(data, `latency_${kind}`, 'p(50)').toFixed(0)} | ${metric(data, `latency_${kind}`, 'p(99)').toFixed(0)} | `
            + `${metric(data, `latency_${kind}`, 'max').toFixed(0)} |`;
    };
    const lines = [
        `# ${NAME}: ${MODE}`,
        '',
        `${new Date().toISOString()}. k3d, through the gateway: ${RATE} POST /reservations/s + 10 GET /slots/{id}/s for ${DURATION_S} s.`,
        'Failed = not 202 (POST) or 200 (GET) within 10 s, on the first attempt.',
        '',
        '| Request | Sent | Failed | Failed % | p50 ms | p99 ms | max ms |',
        '|---|---|---|---|---|---|---|',
        row('POST /reservations', 'reserve'),
        row('GET /slots/{id}', 'read'),
        '',
    ];
    if (RETRY) {
        lines.push(`Retried once with the same Idempotency-Key: ${metric(data, 'retry_ok', 'count')} succeeded, `
            + `${metric(data, 'failed_after_retry', 'count')} still failed.`, '');
    }
    const md = lines.join('\n');
    return { stdout: `\n${md}\n`, [`loadtest/results/${NAME}-${MODE}.md`]: md };
}
