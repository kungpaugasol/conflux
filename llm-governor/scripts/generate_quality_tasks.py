#!/usr/bin/env python3
"""Generate the deterministic Phase 8 objective and judged task datasets."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "benchmarks" / "routing" / "testdata" / "quality_tasks.jsonl"
WORDS = [
    "river", "planet", "signal", "garden", "engine", "harbor", "lantern", "orchard",
    "quartz", "tundra", "meadow", "canyon", "beacon", "kernel", "valley", "journal",
]


def split_for(task_id: str) -> str:
    value = int(hashlib.sha256(task_id.encode("utf-8")).hexdigest()[:8], 16) / 0xFFFFFFFF
    if value < 0.60:
        return "train"
    if value < 0.80:
        return "val"
    return "test"


def task(task_id: str, prompt: str, tier: int, checker: dict | None, judged: bool = False) -> dict:
    return {
        "task_id": task_id,
        "prompt": prompt,
        "tier": tier,
        "checker": checker,
        "split": split_for(task_id),
        "judged": judged,
    }


def tier1() -> list[dict]:
    out: list[dict] = []
    n = 0
    for i in range(1, 21):
        a, b = i * 7 + 3, i * 5 + 2
        op = ["+", "-", "*"][i % 3]
        value = a + b if op == "+" else a - b if op == "-" else a * b
        n += 1
        out.append(task(
            f"t1-{n:03d}",
            f"Compute {a} {op} {b}. Answer only the integer.",
            1,
            {"type": "exact", "expected": str(value), "normalize": "strip"},
        ))
    for i in range(1, 21):
        boxes = i * 3 + 4
        word = WORDS[i % len(WORDS)]
        n += 1
        out.append(task(
            f"t1-{n:03d}",
            f"Read the sentence: 'Warehouse {word} stores {boxes} sealed boxes.' Answer only the number of boxes.",
            1,
            {"type": "exact", "expected": str(boxes), "normalize": "strip"},
        ))
    for i in range(1, 21):
        word = WORDS[(i + 3) % len(WORDS)]
        n += 1
        if i % 4 == 1:
            prompt = f"Answer only the uppercase form of the word '{word}'."
            expected = word.upper()
        elif i % 4 == 2:
            prompt = f"Answer only the number of letters in the word '{word}'."
            expected = str(len(word))
        elif i % 4 == 3:
            prompt = f"Answer only the word '{word}' reversed."
            expected = word[::-1]
        else:
            prompt = f"Answer only the first letter of the word '{word}' followed by its last letter, lowercase."
            expected = (word[0] + word[-1]).lower()
        out.append(task(
            f"t1-{n:03d}", prompt, 1,
            {"type": "exact", "expected": expected, "normalize": "strip"},
        ))
    for i in range(1, 21):
        start = i * 11 + 20
        step = i % 5 + 2
        value = start + step * 4
        n += 1
        out.append(task(
            f"t1-{n:03d}",
            f"An arithmetic sequence starts at {start} and increases by {step}. Answer only its fifth term.",
            1,
            {"type": "exact", "expected": str(value), "normalize": "strip"},
        ))
    return out


def regex_escape(text: str) -> str:
    special = r"\.^$*+?{}[]|()"
    return "".join("\\" + ch if ch in special else ch for ch in text)


def tier2() -> list[dict]:
    out: list[dict] = []
    n = 0
    for i in range(1, 21):
        code = f"KX-{100 + i * 7:03d}"
        n += 1
        out.append(task(
            f"t2-{n:03d}",
            f"Extract the uppercase code from this text and return only that code: 'Route {code} is confirmed.'",
            2,
            {"type": "regex", "pattern": rf"^\s*{regex_escape(code)}\s*$", "flags": "MULTILINE"},
        ))
    for i in range(1, 21):
        a, b = i * 6 + 5, i * 2 + 3
        value = a * b
        n += 1
        out.append(task(
            f"t2-{n:03d}",
            f"Compute {a} times {b}. Return exactly one line in the form 'product={value}' with no spaces.",
            2,
            {"type": "regex", "pattern": rf"^\s*product={value}\s*$", "flags": "MULTILINE"},
        ))
    for i in range(1, 21):
        token = f"{chr(65 + i % 26)}{i:02d}-{(i * 13) % 97:02d}"
        n += 1
        out.append(task(
            f"t2-{n:03d}",
            f"Create an identifier from the prefix '{token[:2]}' and the suffix '{token[3:]}' joined by a hyphen. Return only the identifier in uppercase.",
            2,
            {"type": "regex", "pattern": rf"^\s*{regex_escape(token.upper())}\s*$", "flags": "MULTILINE"},
        ))
    for i in range(1, 21):
        word = WORDS[(i * 3) % len(WORDS)]
        count = word.lower().count("r") + word.lower().count("n")
        n += 1
        out.append(task(
            f"t2-{n:03d}",
            f"Count occurrences of the letters r or n (case-insensitive) in '{word}'. Return exactly 'count={count}'.",
            2,
            {"type": "regex", "pattern": rf"^\s*count={count}\s*$", "flags": "MULTILINE"},
        ))
    return out


def tier3() -> list[dict]:
    out: list[dict] = []
    n = 0

    def add(prompt: str, schema: dict) -> None:
        nonlocal n
        n += 1
        out.append(task(f"t3-{n:03d}", prompt, 3, {"type": "json_schema", "schema": schema}))

    for i in range(1, 21):
        a, b = i + 4, i * 3 + 1
        schema = {
            "type": "object", "additionalProperties": False,
            "required": ["a", "b", "sum", "product"],
            "properties": {
                "a": {"type": "integer", "const": a},
                "b": {"type": "integer", "const": b},
                "sum": {"type": "integer", "const": a + b},
                "product": {"type": "integer", "const": a * b},
            },
        }
        add(f"Return only JSON with keys a, b, sum, product for a={a} and b={b}. Types must match the values.", schema)
    for i in range(1, 21):
        name = WORDS[(i + 2) % len(WORDS)].capitalize()
        count = i * 4 + 1
        active = i % 2 == 0
        schema = {
            "type": "object", "additionalProperties": False,
            "required": ["name", "count", "active"],
            "properties": {
                "name": {"type": "string", "const": name},
                "count": {"type": "integer", "const": count},
                "active": {"type": "boolean", "const": active},
            },
        }
        add(f"Extract the record from: 'name={name}; count={count}; active={'true' if active else 'false'}'. Return only JSON with keys name, count, active.", schema)
    for i in range(1, 21):
        nums = [i, i * 2 + 1, i * 4 - 3, i + 9]
        schema = {
            "type": "object", "additionalProperties": False,
            "required": ["min", "max", "count"],
            "properties": {
                "min": {"type": "integer", "const": min(nums)},
                "max": {"type": "integer", "const": max(nums)},
                "count": {"type": "integer", "const": len(nums)},
            },
        }
        add(f"For the list {nums}, return only JSON with keys min, max, count.", schema)
    for i in range(1, 21):
        category = ["alpha", "beta", "gamma", "delta"][i % 4]
        label = ["low", "mid", "high"][i % 3]
        score = i
        schema = {
            "type": "object", "additionalProperties": False,
            "required": ["category", "label", "score", "tags"],
            "properties": {
                "category": {"type": "string", "const": category},
                "label": {"type": "string", "const": label},
                "score": {"type": "integer", "const": score},
                "tags": {"type": "array", "items": {"type": "string"}, "minItems": 2, "maxItems": 2, "const": [category, label]},
            },
        }
        add(f"Create JSON for category '{category}' with label '{label}', score {score}, and tags containing category then label. Return only the JSON object.", schema)
    return out


def tier4() -> list[dict]:
    out: list[dict] = []
    n = 0

    def add(prompt: str, tests: list[dict]) -> None:
        nonlocal n
        n += 1
        out.append(task(
            f"t4-{n:03d}",
            prompt,
            4,
            {"type": "unit_test", "entrypoint": "solve", "timeout_seconds": 5, "tests": tests},
        ))

    for k in [1, 2, 3, 5, 8]:
        add(f"Write a Python function solve(x) that returns x + {k}. Return only Python code.", [{"args": [v], "expected": v + k} for v in [-2, 0, 4, 9]])
    for k in [2, 3, 4, 6, 10]:
        add(f"Write a Python function solve(x) that returns x * {k}. Return only Python code.", [{"args": [v], "expected": v * k} for v in [-1, 0, 3, 7]])
    for k in [2, 3, 4, 5]:
        add(f"Write a Python function solve(x) that returns x raised to the power {k}. Return only Python code.", [{"args": [v], "expected": v ** k} for v in [-2, 0, 1, 3]])
    for k in [1, 2, 3, 4, 5]:
        add(f"Write a Python function solve(a, b) that returns the larger value plus {k}. Return only Python code.", [{"args": [a, b], "expected": max(a, b) + k} for a, b in [(1, 4), (7, 2), (-3, -1), (5, 5)]])
    for ch in ["a", "e", "i", "o", "u"]:
        add(f"Write a Python function solve(s) that returns how many times the character '{ch}' appears in s. Return only Python code.", [{"args": [s], "expected": s.count(ch)} for s in ["banana", "level", "", "rhythm"]])
    for ch in ["x", "z", "k", "m", "p"]:
        add(f"Write a Python function solve(s) that returns True when s starts with '{ch}', otherwise False. Return only Python code.", [{"args": [s], "expected": s.startswith(ch)} for s in [ch + "abc", "abc", ch, "zzz"]])
    for k in [1, 2, 3]:
        add(f"Write a Python function solve(nums) that returns the sum of numbers greater than {k}. Return only Python code.", [{"args": [nums], "expected": sum(v for v in nums if v > k)} for nums in [[1, 2, 3], [k, k + 1, k + 2], [], [-1, 0, 1]]])
    for k in [1, 2, 3, 4]:
        add(f"Write a Python function solve(nums) that returns a sorted list without duplicates, keeping values at least {k}. Return only Python code.", [{"args": [nums], "expected": sorted({v for v in nums if v >= k})} for nums in [[3, 1, 3, 2], [k, k, k + 1], [], [k - 1, k + 2]]])
    for k in [1, 2, 3]:
        add(f"Write a Python function solve(n) that returns the n-th Fibonacci number (F(0)=0, F(1)=1) plus {k}. Return only Python code.", [{"args": [v], "expected": (0 if v == 0 else 1 if v == 1 else sum((lambda a, b: (a, b))(0, 1))) + k} for v in [0, 1] if False] if False else [{"args": [v], "expected": ([0, 1, 1, 2, 3, 5, 8][v]) + k} for v in [0, 1, 4, 6]])
    for k in [2, 3, 4, 5]:
        add(f"Write a Python function solve(s) that returns s repeated {k} times. Return only Python code.", [{"args": [s], "expected": s * k} for s in ["a", "xy", "", "z"]])
    for k in [1, 2, 3, 4]:
        add(f"Write a Python function solve(x, low, high) that clamps x to [low, high] and then adds {k}. Return only Python code.", [{"args": [x, lo, hi], "expected": max(lo, min(x, hi)) + k} for x, lo, hi in [(0, 0, 10), (15, 0, 10), (-5, 0, 10), (5, 5, 5)]])
    for k in [2, 3, 4, 5]:
        add(f"Write a Python function solve(s) that returns the last {k} characters of s (or all of s if shorter). Return only Python code.", [{"args": [s], "expected": s[-k:]} for s in ["abcdef", "ab", "", "xyz"]])
    for k in [1, 2, 3]:
        add(f"Write a Python function solve(a, b) that returns the absolute difference of a and b minus {k}, but never below 0. Return only Python code.", [{"args": [a, b], "expected": max(0, abs(a - b) - k)} for a, b in [(10, 3), (1, 9), (4, 4), (0, 5)]])
    for k in [1, 2, 3, 4, 5]:
        add(f"Write a Python function solve(nums) that returns how many values are divisible by {k}. Return only Python code.", [{"args": [nums], "expected": sum(1 for v in nums if v % k == 0)} for nums in [[1, 2, 3, 4, 6], [k, k * 2, 1], [], [0, 1]]])
    for k in [1, 2, 3]:
        add(f"Write a Python function solve(a, b) that returns True when a + b is greater than {k}, otherwise False. Return only Python code.", [{"args": [a, b], "expected": a + b > k} for a, b in [(1, 1), (k, 0), (k, 1), (-5, 5)]])
    for k in [2, 3, 4]:
        add(f"Write a Python function solve(s) that returns a list of word lengths for s.split(), with every length multiplied by {k}. Return only Python code.", [{"args": [s], "expected": [len(w) * k for w in s.split()]} for s in ["a bb", "one two three", "", "x"]])
    return out


def judged() -> list[dict]:
    prompts = [
        "Explain why write-ahead logging matters in a transactional database.",
        "Compare optimistic and pessimistic concurrency control in one paragraph.",
        "Describe how a circuit breaker protects a service from cascading failures.",
        "Explain the difference between a token bucket and a sliding window rate limiter.",
        "Outline the tradeoffs of caching responses for an LLM gateway.",
        "Explain why coordinated omission distorts load-test latency measurements.",
        "Describe when an exact cache should be bypassed for a request.",
        "Explain the purpose of a model version in an embeddings cache.",
        "Discuss the risks of executing untrusted generated code during evaluation.",
        "Explain how a hard partition prevents cross-tenant semantic cache hits.",
        "Summarize the strengths and weaknesses of Wilson confidence intervals.",
        "Explain why temperature zero does not guarantee identical model responses.",
        "Describe how a hash-based train-validation-test split reduces leakage.",
        "Explain the role of a fallback chain in model routing.",
        "Discuss how synthetic pricing affects cost-quality comparisons.",
        "Explain what a Pareto frontier tells you about routing strategies.",
        "Describe how a judge model can exhibit position bias.",
        "Explain why pairwise evaluation often uses position swapping.",
        "Discuss the limitations of using a small local judge model.",
        "Describe the difference between hit rate and hit-answer correctness.",
        "Explain why a semantic cache can return a plausible but wrong answer.",
        "Outline how a response cache should interact with authorization checks.",
        "Explain why cost saved by a cache depends on the pricing model.",
        "Describe how retries can change measured provider latency.",
        "Explain why warmup requests are discarded in latency benchmarks.",
        "Discuss the risk of overfitting routing heuristics to a validation split.",
        "Explain the value of recording model digests in benchmark outputs.",
        "Describe how container limits can affect benchmark reproducibility.",
        "Explain why a sandboxed unit-test runner needs a timeout.",
        "Describe the difference between a checker score and a human quality label.",
    ]
    return [task(f"j-{i:03d}", p, 4, None, judged=True) for i, p in enumerate(prompts, 1)]


def main() -> None:
    tasks = tier1() + tier2() + tier3() + tier4() + judged()
    ids = [t["task_id"] for t in tasks]
    if len(ids) != len(set(ids)):
        raise SystemExit("duplicate task_id")
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with OUT.open("w", encoding="utf-8") as fh:
        for item in tasks:
            fh.write(json.dumps(item, sort_keys=True, separators=(",", ":")) + "\n")
    print(f"wrote {len(tasks)} tasks to {OUT}")


if __name__ == "__main__":
    main()
