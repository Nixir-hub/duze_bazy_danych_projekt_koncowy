from __future__ import annotations

import time
from pathlib import Path

import pandas as pd
from sqlalchemy import text

from src.postgres_loader import postgres_engine


ROOT = Path(__file__).resolve().parent.parent
OUTPUT = ROOT / "results" / "tables"
OUTPUT.mkdir(parents=True, exist_ok=True)
from src.postgres_queries import QUERIES


engine = postgres_engine()
timings = []

for name, sql in QUERIES.items():
    started = time.perf_counter()
    frame = pd.read_sql(text(sql), engine)
    elapsed = time.perf_counter() - started
    output = OUTPUT / f"postgres_{name}.csv"
    frame.to_csv(output, index=False)
    timings.append({
        "engine": "PostgreSQL",
        "task": name,
        "rows": len(frame),
        "seconds": elapsed,
    })
    print(name, len(frame), round(elapsed, 3), output)

pd.DataFrame(timings).to_csv(
    OUTPUT / "postgres_q_timings.csv",
    index=False,
)
