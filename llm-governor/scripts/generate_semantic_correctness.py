#!/usr/bin/env python3
"""Generate known-answer paraphrase/negative probes for semantic cache tests."""

from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "benchmarks" / "caching" / "testdata" / "semantic_correctness_pairs.jsonl"


def main() -> None:
    rows = []
    for i in range(1, 51):
        a, b = i + 6, i * 2 + 1
        ans = a + b
        rows.append({
            "id": f"sp-{i:03d}",
            "kind": "positive",
            "base_prompt": f"What is {a} + {b}? Answer only the integer.",
            "query_prompt": f"What is {a} + {b}? Answer only with the integer.",
            "base_expected": str(ans),
            "query_expected": str(ans),
        })
    for i in range(1, 51):
        n = i * 2 + 3
        code = f"PX-{200 + i:03d}"
        rows.append({
            "id": f"sn-{i:03d}",
            "kind": "negative",
            "base_prompt": f"Read this sentence: '{code} contains {n} units.' Answer only the number of units.",
            "query_prompt": f"Read this sentence: '{code} contains {n + 1} units.' Answer only the number of units.",
            "base_expected": str(n),
            "query_expected": str(n + 1),
        })
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with OUT.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
    print(f"wrote {len(rows)} semantic probes to {OUT}")


if __name__ == "__main__":
    main()
