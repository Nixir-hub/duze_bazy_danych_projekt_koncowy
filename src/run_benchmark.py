from __future__ import annotations

import time
from pathlib import Path

import pandas as pd

from src.config import load_config
from src.postgres_loader import postgres_engine
from src.postgres_queries import QUERIES

ROOT = Path(__file__).resolve().parent.parent
OUTPUT = ROOT / "results" / "tables"
MATERIALIZED = ROOT / "results" / "benchmark_materialized" / "postgres"
OUTPUT.mkdir(parents=True, exist_ok=True)
MATERIALIZED.mkdir(parents=True, exist_ok=True)
BENCHMARK = load_config()["benchmark"]
REPETITIONS = int(BENCHMARK["repetitions"])
WARMUP_REPETITIONS = int(BENCHMARK["warmup_repetitions"])
engine = postgres_engine()

rows = []
for name, sql in QUERIES.items():
    output_path = MATERIALIZED / f"{name}.csv"
    for repetition in range(1, WARMUP_REPETITIONS + REPETITIONS + 1):
        started = time.perf_counter()
        result = pd.read_sql(sql, engine)
        result.to_csv(output_path, index=False)
        elapsed = time.perf_counter() - started
        output_bytes = output_path.stat().st_size
        if repetition <= WARMUP_REPETITIONS:
            print(name, "warmup", round(elapsed, 3), len(result), output_bytes)
            continue
        rows.append({
            "engine": "PostgreSQL",
            "task": name,
            "repetition": repetition - WARMUP_REPETITIONS,
            "seconds": elapsed,
            "result_rows": len(result),
            "output_bytes": output_bytes,
            "scope": "query_fetch_to_pandas_and_write_csv",
        })
        print(name, repetition - WARMUP_REPETITIONS, round(elapsed, 3), len(result), output_bytes)

benchmark = pd.DataFrame(rows)
benchmark.to_csv(OUTPUT / "postgres_benchmark_repetitions.csv", index=False)
summary = benchmark.groupby(["engine", "task"], as_index=False).agg(
    median_seconds=("seconds", "median"),
    min_seconds=("seconds", "min"),
    max_seconds=("seconds", "max"),
    mean_seconds=("seconds", "mean"),
    result_rows=("result_rows", "first"),
    output_bytes=("output_bytes", "first"),
)
summary.to_csv(OUTPUT / "postgres_benchmark_summary.csv", index=False)
print("Saved PostgreSQL repetition and summary tables")
