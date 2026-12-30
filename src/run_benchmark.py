from __future__ import annotations

import time
from pathlib import Path

import pandas as pd
from sqlalchemy import text

from src.config import load_config
from src.postgres_loader import postgres_engine
from src.run_postgres_analysis import QUERIES


ROOT = Path(__file__).resolve().parent.parent
OUTPUT = ROOT / "results" / "tables"
BENCHMARK = load_config()["benchmark"]
REPETITIONS = int(BENCHMARK["repetitions"])
WARMUP_REPETITIONS = int(BENCHMARK["warmup_repetitions"])
engine = postgres_engine()

rows = []
for name, sql in QUERIES.items():
    count_sql = text(f"SELECT COUNT(*) AS result_rows FROM ({sql}) AS benchmark_query")

    for repetition in range(1, WARMUP_REPETITIONS + REPETITIONS + 1):
        started = time.perf_counter()
        repetition_rows = int(pd.read_sql(count_sql, engine).iloc[0, 0])
        elapsed = time.perf_counter() - started
        if repetition <= WARMUP_REPETITIONS:
            continue
        rows.append({
            "engine": "PostgreSQL",
            "task": name,
            "cold_warm": "single" if WARMUP_REPETITIONS == 0 else "warm",
            "repetition": repetition - WARMUP_REPETITIONS,
            "seconds": elapsed,
            "result_rows": repetition_rows,
        })
        print(name, repetition, round(elapsed, 3), repetition_rows)

benchmark = pd.DataFrame(rows)
benchmark.to_csv(OUTPUT / "postgres_benchmark_repetitions.csv", index=False)

summary = (
    benchmark.groupby(["engine", "task"], as_index=False)
    .agg(
        median_seconds=("seconds", "median"),
        min_seconds=("seconds", "min"),
        max_seconds=("seconds", "max"),
        mean_seconds=("seconds", "mean"),
        result_rows=("result_rows", "first"),
    )
)
summary.to_csv(OUTPUT / "postgres_benchmark_summary.csv", index=False)
