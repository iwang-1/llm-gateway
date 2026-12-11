Load test: 2000 requests per run at concurrency 32, 200 distinct prompts, fake upstream sleeping 50 ms per call, median of 3 runs per row. Primary model failure rate is 25% (100% in the last two rows). Raw data: results.json.

| Scenario | Req/s (min-max) | p50 ms | p95 ms | p99 ms | Error rate | Upstream calls | Fallbacks | Cache hits |
|---|---|---|---|---|---|---|---|---|
| baseline (no fallback, no cache) | 269.8 (253.0-331.3) | 70.5 | 333.3 | 513.2 | 25.00% | 2000 | 0 | 0 |
| fallback | 110.4 (81.5-372.6) | 198.3 | 786.0 | 1305.8 | 0.00% | 2500 | 500 | 0 |
| cache | 312.6 (307.1-330.0) | 55.3 | 370.2 | 637.9 | 3.30% | 266 | 0 | 1734 |
| fallback + cache | 303.6 (293.3-313.7) | 56.3 | 365.1 | 611.9 | 0.00% | 250 | 50 | 1800 |
| stream, no fallback | 395.8 (393.0-417.4) | 65.3 | 161.5 | 326.3 | 25.00% | 2000 | 0 | 0 |
| stream, fallback | 337.9 (300.3-356.1) | 67.1 | 165.1 | 288.6 | 0.00% | 2500 | 500 | 0 |
| primary down, fallback | 177.7 (177.6-216.6) | 143.4 | 376.6 | 483.8 | 0.00% | 4000 | 2000 | 0 |
| primary down, fallback + breaker | 433.3 (323.3-437.7) | 61.0 | 158.2 | 300.5 | 0.00% | 2032 | 2000 | 0 |
