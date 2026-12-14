"""Embedding RPC latency benchmark across backends and transports."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import socket
import sys
import tempfile
import time
from pathlib import Path

import grpc
import numpy as np

SERVICE_ROOT = Path(__file__).resolve().parents[2]
REPO_ROOT = Path(__file__).resolve().parents[4]
if str(SERVICE_ROOT) not in sys.path:
    sys.path.insert(0, str(SERVICE_ROOT))

from app.config import Settings
from app.grpc_server import start_server
from embeddings.generators import create_generator
from intelligence.v1 import intelligence_pb2, intelligence_pb2_grpc

DEFAULT_OUTPUT = REPO_ROOT / "benchmarks" / "baseline" / "phase5-embed.txt"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _percentiles(samples_ms: list[float]) -> tuple[float, float, float]:
    arr = np.array(samples_ms, dtype=float)
    return (
        float(np.percentile(arr, 50)),
        float(np.percentile(arr, 95)),
        float(np.percentile(arr, 99)),
    )


async def measure(
    *,
    backend: str,
    transport: str,
    batch_size: int,
    iterations: int,
    generator,
    tmp_dir: Path,
) -> list[float]:
    if transport == "uds":
        addr = f"unix://{tmp_dir / f'{backend}-{transport}-{batch_size}.sock'}"
    else:
        addr = f"tcp://127.0.0.1:{_free_port()}"
    cfg = Settings(
        grpc_addr=addr,
        embed_backend=backend,
        embed_dim=384,
        max_batch=max(32, batch_size),
    )
    server, target = await start_server(cfg, generator=generator)
    channel = grpc.aio.insecure_channel(target)
    stub = intelligence_pb2_grpc.IntelligenceServiceStub(channel)
    texts = [f"benchmark sample {i}" for i in range(batch_size)]
    request = intelligence_pb2.EmbedRequest(texts=texts, normalize=True)
    try:
        for _ in range(3):
            await stub.Embed(request)
        samples_ms: list[float] = []
        for _ in range(iterations):
            started = time.perf_counter()
            await stub.Embed(request)
            samples_ms.append((time.perf_counter() - started) * 1000.0)
        return samples_ms
    finally:
        await channel.close()
        await server.stop(0.5)
        await server.wait_for_termination()


async def run(args: argparse.Namespace) -> dict:
    logging.basicConfig(level=logging.WARNING)
    backends = [item.strip() for item in args.backends.split(",") if item.strip()]
    transports = [item.strip() for item in args.transports.split(",") if item.strip()]
    batches = [int(item) for item in args.batches.split(",") if item.strip()]
    rows: list[dict] = []
    skipped: dict[str, str] = {}

    with tempfile.TemporaryDirectory(prefix="embed-bench-") as tmp:
        tmp_dir = Path(tmp)
        generators = {}
        for backend in backends:
            cfg = Settings(
                embed_backend=backend,
                embed_model=args.embed_model,
                embed_dim=384,
                max_batch=max(32, max(batches)),
            )
            try:
                generators[backend] = create_generator(cfg)
            except Exception as exc:  # noqa: BLE001
                skipped[backend] = f"{type(exc).__name__}: {exc}"
        for backend in backends:
            for transport in transports:
                for batch_size in batches:
                    if backend in skipped:
                        rows.append(
                            {
                                "backend": backend,
                                "transport": transport,
                                "batch": batch_size,
                                "status": "skipped",
                                "reason": skipped[backend],
                            }
                        )
                        continue
                    try:
                        samples = await measure(
                            backend=backend,
                            transport=transport,
                            batch_size=batch_size,
                            iterations=args.iterations,
                            generator=generators[backend],
                            tmp_dir=tmp_dir,
                        )
                        p50, p95, p99 = _percentiles(samples)
                        rows.append(
                            {
                                "backend": backend,
                                "transport": transport,
                                "batch": batch_size,
                                "status": "measured",
                                "p50_ms": round(p50, 4),
                                "p95_ms": round(p95, 4),
                                "p99_ms": round(p99, 4),
                                "samples": len(samples),
                            }
                        )
                    except Exception as exc:  # noqa: BLE001
                        rows.append(
                            {
                                "backend": backend,
                                "transport": transport,
                                "batch": batch_size,
                                "status": "skipped",
                                "reason": f"{type(exc).__name__}: {exc}",
                            }
                        )
    return {"iterations": args.iterations, "rows": rows, "skipped": skipped}


def render(result: dict) -> str:
    lines = [
        "# Phase 5 embedding benchmark",
        "# backends=fake,real,onnx; transports=uds,tcp_loopback; batches=1,8",
        f"# iterations={result['iterations']}",
        f"# skipped={json.dumps(result['skipped'], sort_keys=True)}",
        "",
        f"{'backend':<10} {'transport':<14} {'batch':>5} {'p50_ms':>10} {'p95_ms':>10} {'p99_ms':>10} {'samples':>7}  status",
    ]
    for row in result["rows"]:
        if row["status"] == "measured":
            lines.append(
                f"{row['backend']:<10} {row['transport']:<14} {row['batch']:>5} "
                f"{row['p50_ms']:>10.4f} {row['p95_ms']:>10.4f} {row['p99_ms']:>10.4f} "
                f"{row['samples']:>7}  measured"
            )
        else:
            lines.append(
                f"{row['backend']:<10} {row['transport']:<14} {row['batch']:>5} "
                f"{'-':>10} {'-':>10} {'-':>10} {'-':>7}  skipped ({row.get('reason', '')})"
            )
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Embedding RPC latency benchmark")
    parser.add_argument("--backends", default="fake,real,onnx")
    parser.add_argument("--transports", default="uds,tcp")
    parser.add_argument("--batches", default="1,8")
    parser.add_argument("--iterations", type=int, default=40)
    parser.add_argument("--embed-model", default="sentence-transformers/all-MiniLM-L6-v2")
    parser.add_argument("--output", default=str(DEFAULT_OUTPUT))
    args = parser.parse_args(argv)
    result = asyncio.run(run(args))
    text = render(result)
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(text)
    print(text, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
