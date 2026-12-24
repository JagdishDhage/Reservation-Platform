# Results

Rule: every number here comes from a real run (CLAUDE.md hard rule 8). A row with no run says `NOT RUN`.

Machine used for runs: NOT RUN

| # | Failure mode | Metric | Naive | Fixed | Run date / command |
|---|---|---|---|---|---|
| 1 | dual-write | lost events | NOT RUN | NOT RUN | |
| 2 | double-submit | duplicates created | NOT RUN | NOT RUN | |
| 3 | duplicate-delivery | double effects | NOT RUN | NOT RUN | |
| 4 | last-slot-race | oversold count | NOT RUN | NOT RUN | |
| 5 | saga-compensation | leaked capacity | NOT RUN | NOT RUN | |
| 6 | cache-stampede | DB queries per expiry | NOT RUN | NOT RUN | |
| 7 | poison-message | time blocked / messages parked | NOT RUN | NOT RUN | |
| 8 | cascading-failure | gateway error rate, p99 | NOT RUN | NOT RUN | |
| 9 | tracing-drill | time to find slow span | NOT RUN | NOT RUN | |
| 10 | load-report | throughput, p50/p95/p99 | NOT RUN | NOT RUN | |
