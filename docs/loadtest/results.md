Load test: 2000 requests per run at concurrency 32, 200 distinct prompts, fake upstream sleeping 50 ms per call, median of 3 runs per row. Primary model failure rate is 25% (100% in the last two rows). Raw data: results.json.

| Scenario | Req/s (min-max) | p50 ms | p95 ms | p99 ms | Error rate | Upstream calls | Fallbacks | Cache hits |
|---|---|---|---|---|---|---|---|---|
| baseline (no fallback, no cache) | 299.6 (229.8-305.5) | 81.5 | 223.3 | 445.8 | 25.00% | 2000 | 0 | 0 |
| fallback | 163.0 (161.0-391.4) | 147.3 | 518.3 | 765.5 | 0.00% | 2500 | 500 | 0 |
| cache | 278.4 (273.8-303.6) | 63.9 | 385.3 | 708.4 | 3.30% | 266 | 0 | 1734 |
| fallback + cache | 286.6 (264.9-308.2) | 56.5 | 410.8 | 697.5 | 0.00% | 250 | 50 | 1800 |
| stream, no fallback | 362.6 (342.1-394.7) | 82.6 | 116.2 | 271.6 | 25.00% | 2000 | 0 | 0 |
| stream, fallback | 270.0 (254.8-321.9) | 95.5 | 203.1 | 325.2 | 0.00% | 2500 | 500 | 0 |
| primary down, fallback | 167.1 (165.1-188.8) | 151.1 | 445.8 | 670.7 | 0.00% | 4000 | 2000 | 0 |
| primary down, fallback + breaker | 349.2 (333.7-352.5) | 75.2 | 166.3 | 401.7 | 0.00% | 2032 | 2000 | 0 |
