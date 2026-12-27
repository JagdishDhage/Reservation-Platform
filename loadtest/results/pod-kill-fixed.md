# pod-kill: fixed

2026-12-27T13:11:13.240Z. k3d, through the gateway: 20 POST /reservations/s + 10 GET /slots/{id}/s for 90 s.
Failed = not 202 (POST) or 200 (GET) within 10 s, on the first attempt.

| Request | Sent | Failed | Failed % | p50 ms | p99 ms | max ms |
|---|---|---|---|---|---|---|
| POST /reservations | 1801 | 9 | 0.50% | 19 | 639 | 10002 |
| GET /slots/{id} | 901 | 4 | 0.44% | 11 | 472 | 10000 |

Retried once with the same Idempotency-Key: 9 succeeded, 0 still failed.
