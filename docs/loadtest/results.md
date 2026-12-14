Load test: 2000 requests per run at concurrency 32, 200 distinct prompts, fake upstream sleeping 50 ms per call, median of 3 runs per row. Primary model failure rate is 25% (100% in the last two rows). Raw data: results.json.

| Scenario | Req/s (min-max) | p50 ms | p95 ms | p99 ms | Error rate | Upstream calls | Fallbacks | Cache hits |
|---|---|---|---|---|---|---|---|---|
| baseline (no fallback, no cache) | 222.9 (114.6-406.9) | 84.2 | 451.5 | 770.9 | 25.00% | 2000 | 0 | 0 |
| fallback | 303.0 (82.3-379.4) | 62.4 | 255.8 | 475.1 | 0.00% | 2500 | 500 | 0 |
| cache | 311.5 (306.4-314.0) | 61.3 | 349.2 | 602.2 | 3.30% | 266 | 0 | 1734 |
| fallback + cache | 119.2 (99.0-200.6) | 135.9 | 979.6 | 1909.0 | 0.00% | 250 | 50 | 1800 |
| stream, no fallback | 393.9 (358.3-437.8) | 71.9 | 118.8 | 248.8 | 25.00% | 2000 | 0 | 0 |
| stream, fallback | 339.6 (335.9-340.4) | 73.0 | 167.2 | 183.4 | 0.00% | 2500 | 500 | 0 |
| primary down, fallback | 229.9 (227.4-231.9) | 136.5 | 161.9 | 197.0 | 0.00% | 4000 | 2000 | 0 |
| primary down, fallback + breaker | 470.6 (470.5-482.8) | 61.4 | 91.1 | 218.4 | 0.00% | 2032 | 2000 | 0 |
