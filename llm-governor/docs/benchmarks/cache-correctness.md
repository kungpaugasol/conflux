# Cache correctness benchmarks (Phase 8)

Generated from committed raw results by `make bench-quality`. Cost numbers use **synthetic, tier-proportional, not real vendor pricing**.

## Methodology

- Source commit `b9db13f0b43e3b65ad370623e7ae9e3c6e6b5e7b` with the environment fingerprint recorded in every result JSON: Intel(R) Xeon(R) W-2123 CPU @ 3.60GHz, 8 cores, kernel `7.3.7-2-cachyos`, CPU governor `powersave`, Go `go version go1.27.4-X:nodwarf5 linux/amd64`, Python `3.14.10`, Docker `29.10.1`.
- Exact cache checks run through the gateway with Redis; first requests must miss, cache hits must return byte-identical answer content to the live answer for the same key, and 100 single-field request mutations (ten per key field) must miss.
- Semantic cache uses the real `sentence-transformers/all-MiniLM-L6-v2` embedder behind the gateway over a 100-item known-answer paraphrase/negative corpus with unique hard partitions. Thresholds are swept at 0.90, 0.95, and 0.98.
- False hit definition: a semantic cache hit whose returned answer fails the task checker, divided by all queries (positive + negative). Hit-answer correctness is the checker pass rate among semantic hits. Wilson 95% confidence intervals are reported.
- Semantic latency uses open-loop constant-arrival-rate load at 4.0 rps, intended-start latency, base-2 HDR histograms (3 significant digits), 2 discarded warmups, and 5 runs per hit/miss cell; p50 CV > 10% flags `UNSTABLE`.

## Exact cache

Sample size: 100 unique requests using `qwen2.5-coder:7b`.

| assertion | result | count / expected |
|---|---|---:|
| cached answer bytes identical to live | PASS | 100 / 100 |
| full HTTP response body bytes identical | PASS | 100 / 100 |
| first request misses | PASS | 100 / 100 |
| second identical request hits exact cache | PASS | 100 / 100 |
| changed-parameter request misses | PASS | 100 / 100 |

All exact-cache assertions passed: `True`. Mutation fields covered: max_tokens, top_p, seed, stop, temperature, system_prompt, user_text, model, presence_penalty, history.

## Semantic cache threshold sweep

| threshold | hits / queries (hit rate, Wilson CI) | hit-answer correctness (Wilson CI) | false hits / queries (false-hit rate, Wilson CI) | synthetic cost saved / 100 queries (micro-USD) | hit p50 ms median (min-max) | miss p50 ms median (min-max) | p50 saved ms | flag |
|---:|---|---|---|---:|---|---|---:|---|
| 0.90 | 100 / 100 (1.0000 [0.9630, 1.0000]) | 0.5000 [0.4038, 0.5962] | 50 / 100 (0.5000 [0.4038, 0.5962]) | 2187.50 | 30.536 (29.928-32.376) | 107.616 (105.888-109.024) | 77.08 | stable |
| 0.95 | 94 / 100 (0.9400 [0.8752, 0.9722]) | 0.5319 [0.4318, 0.6295] | 44 / 100 (0.4400 [0.3467, 0.5377]) | 2275.00 | 30.968 (28.936-32.472) | 106.400 (105.376-108.960) | 75.432 | stable |
| 0.98 | 56 / 100 (0.5600 [0.4623, 0.6533]) | 0.8929 [0.7853, 0.9500] | 6 / 100 (0.0600 [0.0278, 0.1248]) | 2275.00 | 30.184 (28.088-30.680) | 105.312 (102.112-106.336) | 75.128 | stable |

Safety criterion (predeclared): recommend only if false_hits == 0 and 95% Wilson upper bound on false_hit_rate <= 0.05. Safe thresholds: none. Recommendation: none: no tested threshold meets the predeclared safety criterion.

### False-hit breakdown by probe kind

| threshold | positive hits | positive false hits | negative hits | negative false hits |
|---:|---:|---:|---:|---:|
| 0.90 | 50 | 0 | 50 | 50 |
| 0.95 | 50 | 0 | 44 | 44 |
| 0.98 | 50 | 0 | 6 | 6 |

Raw per-threshold tables are in `semantic_false_hits.json` and `semantic_cache.json`; full probes are in `semantic_threshold_*.json`. Cost figures use **synthetic, tier-proportional, not real vendor pricing**.

## Limitations

- Exact-cache body-byte equality is reported separately from answer-content equality because response envelopes can include gateway/provider metadata; the assertion is on answer bytes.
- Semantic findings depend on the local embedding model version, corpus wording, and hard-partition construction; they do not guarantee safe thresholds on other corpora or embedding models.
- The semantic corpus is deliberately small and authored; Wilson intervals reflect probe count, not production prevalence. A threshold with zero observed false hits can still have a non-zero false-hit upper bound.
- Cache correctness is exercised through the gateway with local models; provider nondeterminism at other temperatures is out of scope (requests use temperature 0).
