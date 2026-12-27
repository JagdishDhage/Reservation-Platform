# Cascading failure (failure mode 8): fixed

2026-12-27T06:51:28.305Z. Through the gateway: 50 POST /reservations/s + 20 GET /slots/{id}/s for 75 s.
Inventory's availability endpoint +5000 ms from 15 s to 45 s. Failed = not 202/200 within 10 s. Slow = answered after more than 2 s.

| Request | Phase | Requests | Failed | Slow (>2 s) | p50 ms | p99 ms | max ms |
|---|---|---|---|---|---|---|---|
| POST /reservations | before | 750 | 0.0% | 0.0% | 12 | 460 | 645 |
| POST /reservations | during | 1500 | 0.0% | 0.0% | 8 | 511 | 520 |
| POST /reservations | after | 1501 | 0.0% | 0.0% | 9 | 34 | 83 |
| GET /slots/{id} | before | 300 | 0.0% | 0.0% | 4 | 14 | 18 |
| GET /slots/{id} | during | 600 | 0.0% | 0.0% | 4 | 17 | 56 |
| GET /slots/{id} | after | 601 | 0.0% | 0.0% | 4 | 16 | 40 |
