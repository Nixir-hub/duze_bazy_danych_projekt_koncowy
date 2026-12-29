from pathlib import Path

import pandas as pd


processed = Path(__file__).resolve().parent.parent / "data" / "processed"

for parquet_path in sorted(processed.glob("year=*/*.parquet")):
    frame = pd.read_parquet(parquet_path)
    if "measurement_ts" in frame.columns:
        frame["measurement_ts"] = pd.to_datetime(
            frame["measurement_ts"],
            errors="coerce",
            format="mixed",
        ).dt.as_unit("us")

    temporary = parquet_path.with_suffix(".tmp.parquet")
    frame.to_parquet(temporary, index=False)
    temporary.replace(parquet_path)
    print("NORMALIZED", parquet_path)
