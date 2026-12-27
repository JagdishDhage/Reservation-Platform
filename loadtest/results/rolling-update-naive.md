# rolling-update: naive

2026-12-27T11:50:26.654Z. k3d, through the gateway: 20 POST /reservations/s + 10 GET /slots/{id}/s for 150 s.
Failed = not 202 (POST) or 200 (GET) within 10 s, on the first attempt.

| Request | Sent | Failed | Failed % | p50 ms | p99 ms | max ms |
|---|---|---|---|---|---|---|
| POST /reservations | 3000 | 202 | 6.73% | 16 | 1765 | 3309 |
| GET /slots/{id} | 1501 | 98 | 6.53% | 9 | 1083 | 2482 |
