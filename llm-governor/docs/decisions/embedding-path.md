# Phase 5 Embedding Path Data

Data only; no architecture recommendation.

Source: `benchmarks/baseline/phase5-embed.txt` (iterations=40 per cell, fake/real/onnx, UDS and TCP loopback, batch 1 and 8).

| backend | transport | batch | p50_ms | p95_ms | p99_ms | samples |
|---|---|---:|---:|---:|---:|---:|
| fake | uds | 1 | 1.0026 | 1.2409 | 1.2830 | 40 |
| fake | uds | 8 | 2.9855 | 5.4614 | 5.6213 | 40 |
| fake | tcp | 1 | 1.9584 | 2.9704 | 3.0397 | 40 |
| fake | tcp | 8 | 5.3674 | 7.9449 | 8.5743 | 40 |
| real | uds | 1 | 9.0040 | 20.3393 | 22.5327 | 40 |
| real | uds | 8 | 13.3926 | 17.1607 | 21.7903 | 40 |
| real | tcp | 1 | 9.5621 | 10.0036 | 11.8127 | 40 |
| real | tcp | 8 | 16.2194 | 19.8736 | 24.6353 | 40 |
| onnx | uds | 1 | 3.1437 | 4.3528 | 4.7728 | 40 |
| onnx | uds | 8 | 7.3311 | 12.2678 | 12.6325 | 40 |
| onnx | tcp | 1 | 2.6886 | 3.3905 | 3.9514 | 40 |
| onnx | tcp | 8 | 7.1706 | 8.7095 | 10.7217 | 40 |

decision: pending Phase 6
