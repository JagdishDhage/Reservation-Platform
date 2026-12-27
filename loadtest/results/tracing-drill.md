# Tracing drill (failure mode 9): automated check, payment-service LATENCY_MS=2000

2026-12-27T08:42:26.062Z. 5 reservations through the gateway, one per second. Read from Tempo. Decided after = gateway start to the end of reservation-service's last span (final status written). Trace duration = to the last span of any service. Slowest span = largest self time (its duration minus time covered by its child spans).

| # | Trace id | Final status | Decided after ms | Trace duration ms | Slowest span (service / name) | Self time ms | Spans | Services |
|---|---|---|---|---|---|---|---|---|
| 1 | `36d94c230f83602a2c48269c832cd561` | CONFIRMED | 2376 | 6239 | payment-service / payment.provider.charge | 2001 | 42 | 5 |
| 2 | `b6c3893b399c2a02b74d13be360ba1bc` | CONFIRMED | 3313 | 9246 | payment-service / payment.provider.charge | 2001 | 42 | 5 |
| 3 | `55f386034d63df68c236f65edf65bffe` | CONFIRMED | 4280 | 8182 | payment-service / payment.provider.charge | 2001 | 42 | 5 |
| 4 | `6e6554a2c2c557d8dd07406f02bd94c6` | CONFIRMED | 5277 | 7149 | payment-service / payment.provider.charge | 2001 | 42 | 5 |
| 5 | `a91ea47987affabb150593647a7b0e0b` | CONFIRMED | 6279 | 6290 | payment-service / payment.provider.charge | 2001 | 42 | 5 |
