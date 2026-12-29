from __future__ import annotations

import os
import io
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text


def postgres_engine():
    return create_engine(
        "postgresql+psycopg://"
        f"{os.getenv('POSTGRES_USER', 'gios')}:"
        f"{os.getenv('POSTGRES_PASSWORD', 'gios')}@"
        f"{os.getenv('POSTGRES_HOST', 'localhost')}:"
        f"{os.getenv('POSTGRES_PORT', '5432')}/"
        f"{os.getenv('POSTGRES_DB', 'gios')}"
    )


def load_partition(engine, parquet_path: str | Path, if_exists: str = "append") -> int:
    frame = pd.read_parquet(parquet_path)
    columns = [
        "station_id",
        "sensor_id",
        "pollutant_code",
        "measurement_time_raw",
        "measurement_ts",
        "value",
        "unit",
        "source_year",
        "source_file",
        "quality_flag",
    ]
    frame = frame[[column for column in columns if column in frame.columns]]
    frame.to_sql(
        "fact_measurement",
        engine,
        if_exists=if_exists,
        index=False,
        chunksize=50_000,
        method="multi",
    )
    return len(frame)


def create_schema(engine):
    schema = Path(__file__).resolve().parent.parent / "sql" / "schema.sql"
    statements = [
        part.strip()
        for part in schema.read_text(encoding="utf-8").split(";")
        if part.strip()
    ]
    with engine.begin() as connection:
        for statement in statements:
            connection.execute(text(statement))


def copy_partition(conn, parquet_path: str | Path) -> int:
    frame = pd.read_parquet(parquet_path)
    columns = [
        "station_id",
        "sensor_id",
        "pollutant_code",
        "measurement_time_raw",
        "measurement_ts",
        "value",
        "unit",
        "source_year",
        "source_file",
        "quality_flag",
    ]
    missing = [column for column in columns if column not in frame.columns]
    if missing:
        raise ValueError(f"Brak kolumn kanonicznych: {missing}")

    frame = frame[columns].copy()
    frame["measurement_ts"] = pd.to_datetime(
        frame["measurement_ts"],
        errors="coerce",
        format="mixed",
    )

    copy_sql = """
        COPY fact_measurement (
            station_id, sensor_id, pollutant_code, measurement_time_raw,
            measurement_ts, value, unit, source_year, source_file, quality_flag
        ) FROM STDIN WITH (FORMAT CSV)
    """
    with conn.cursor() as cursor:
        with cursor.copy(copy_sql) as copy:
            for start in range(0, len(frame), 50_000):
                chunk = frame.iloc[start:start + 50_000]
                buffer = io.StringIO(newline="")
                chunk.to_csv(
                    buffer,
                    index=False,
                    header=False,
                    na_rep="",
                    date_format="%Y-%m-%d %H:%M:%S",
                )
                copy.write(buffer.getvalue())
    return len(frame)
