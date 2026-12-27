# Tracing drill (failure mode 9): automated check, baseline

2026-12-27T08:42:55.574Z. 5 reservations through the gateway, one per second. Read from Tempo. Decided after = gateway start to the end of reservation-service's last span (final status written). Trace duration = to the last span of any service. Slowest span = largest self time (its duration minus time covered by its child spans).

| # | Trace id | Final status | Decided after ms | Trace duration ms | Slowest span (service / name) | Self time ms | Spans | Services |
|---|---|---|---|---|---|---|---|---|
| 1 | `bff15c2f9f08340bfcd569749469898e` | CONFIRMED | 393 | 401 | payment-service / payment.events send | 37 | 42 | 5 |
| 2 | `5a07ffc13608267a70b4a0d44370ef8a` | CONFIRMED | 307 | 314 | reservation-service / http post /reservations | 9 | 42 | 5 |
| 3 | `1f27d629e65f67c5ea983dd7b2c14614` | CONFIRMED | 292 | 299 | reservation-service / http post /reservations | 8 | 42 | 5 |
| 4 | `30cd0ba9db91258306ef96090eb07210` | CONFIRMED | 322 | 328 | payment-service / reservation.events process | 15 | 42 | 5 |
| 5 | `cc0acc2cb73ab1c5ff582299e50a3c07` | CONFIRMED | 440 | 448 | inventory-service / reservation.events process | 10 | 42 | 5 |
