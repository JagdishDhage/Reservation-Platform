# Cascading failure (failure mode 8): naive

2026-12-27T06:49:58.336Z. Through the gateway: 50 POST /reservations/s + 20 GET /slots/{id}/s for 75 s.
Inventory's availability endpoint +5000 ms from 15 s to 45 s. Failed = not 202/200 within 10 s. Slow = answered after more than 2 s.

| Request | Phase | Requests | Failed | Slow (>2 s) | p50 ms | p99 ms | max ms |
|---|---|---|---|---|---|---|---|
| POST /reservations | before | 750 | 0.0% | 0.0% | 14 | 591 | 739 |
| POST /reservations | during | 1286 | 0.0% | 94.3% | 5526 | 7484 | 7747 |
| POST /reservations | after | 1500 | 0.0% | 0.0% | 12 | 72 | 313 |
| GET /slots/{id} | before | 300 | 0.0% | 0.0% | 4 | 17 | 51 |
| GET /slots/{id} | during | 597 | 0.0% | 12.9% | 776 | 2609 | 2753 |
| GET /slots/{id} | after | 601 | 0.0% | 0.0% | 4 | 35 | 305 |
