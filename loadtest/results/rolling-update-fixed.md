# rolling-update: fixed

2026-12-27T12:04:21.332Z. k3d, through the gateway: 20 POST /reservations/s + 10 GET /slots/{id}/s for 150 s.
Failed = not 202 (POST) or 200 (GET) within 10 s, on the first attempt.

| Request | Sent | Failed | Failed % | p50 ms | p99 ms | max ms |
|---|---|---|---|---|---|---|
| POST /reservations | 3000 | 0 | 0.00% | 16 | 73 | 1897 |
| GET /slots/{id} | 1501 | 0 | 0.00% | 8 | 32 | 1085 |
