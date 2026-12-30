from __future__ import annotations

import argparse
import re
from pathlib import Path

import pandas as pd

from src.etl import read_gios_wide_workbook, sha256_file


PROJECT_ROOT = Path(__file__).resolve().parent.parent
POLLUTANTS = ("PM10", "PM25", "PM2.5", "NO2", "SO2", "O3")


def resolve_member_name(zip_path: Path, year: int, pollutant: str, averaging: str) -> str | None:
    import zipfile

    source_names = {
        "PM25": ("PM25", "PM2.5"),
        "PM2.5": ("PM25", "PM2.5"),
    }.get(pollutant, (pollutant,))

    with zipfile.ZipFile(zip_path) as archive:
        members = archive.namelist()

    for member in members:
        name = Path(member).name
        if not name.endswith(".xlsx"):
            continue
        match = re.match(r"^(\d{4})_(.+)_([124]g)\.xlsx$", name)
        if not match:
            continue
        member_year = int(match.group(1))
        member_pollutant = match.group(2)
        member_averaging = match.group(3)
        if member_year == year and member_averaging == averaging:
            if member_pollutant in source_names:
                return member
    return None


def load_metadata(raw_dir: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    path = raw_dir / "Metadane oraz kody stacji i stanowisk pomiarowych.xlsx"
    stations = pd.read_excel(path, sheet_name="STACJE")
    sensors = pd.read_excel(path, sheet_name="STANOWISKA")

    stations = stations.rename(columns={
        "Kod stacji": "station_id",
        "Nazwa stacji": "station_name",
        "Wojewodztwo": "voivodeship",
        "Województwo": "voivodeship",
        "Miejscowość": "location_name",
        "WGS84 φ N": "latitude",
        "WGS84 λ E": "longitude",
    })

    sensors = sensors.rename(columns={
        "Kod stanowiska": "sensor_id",
        "Kod stacji": "station_id",
        "Nazwa stacji": "station_name",
        "Wskaźnik - kod": "pollutant_code",
        "Czas uśredniania": "averaging",
        "Typ pomiaru": "measurement_type",
        "Data uruchomienia": "active_from",
        "Data zamknięcia": "active_to",
        "Województwo": "voivodeship",
    })

    for column in ("active_from", "active_to"):
        if column in sensors.columns:
            sensors[column] = pd.to_datetime(
                sensors[column],
                errors="coerce",
                format="mixed",
            )

    station_columns = [
        "station_id", "station_name", "location_name", "voivodeship",
        "latitude", "longitude",
    ]
    sensor_columns = [
        "sensor_id", "station_id", "pollutant_code", "averaging",
        "measurement_type", "active_from", "active_to", "voivodeship",
    ]
    for frame, columns in ((stations, station_columns), (sensors, sensor_columns)):
        for column in columns:
            if column not in frame.columns:
                frame[column] = pd.NA

    return stations[station_columns].drop_duplicates("station_id"), sensors[sensor_columns].drop_duplicates("sensor_id")


def archive_for_year(raw_dir: Path, year: int) -> Path | None:
    candidates = sorted(raw_dir.glob("*"))
    for candidate in candidates:
        if candidate.suffix.lower() == ".zip" and re.search(rf"(?:^|[^0-9]){year}(?:[^0-9]|$)", candidate.name):
            return candidate
    return None


def build_full_dataset(
    raw_dir: Path,
    processed_dir: Path,
    start_year: int = 2015,
    end_year: int = 2024,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    processed_dir.mkdir(parents=True, exist_ok=True)
    report_rows: list[dict] = []
    stations, sensors = load_metadata(raw_dir)

    for year in range(start_year, end_year + 1):
        archive = archive_for_year(raw_dir, year)
        if archive is None:
            report_rows.append({
                "year": year,
                "pollutant": None,
                "file": None,
                "rows": 0,
                "non_null_values": 0,
                "sensors": 0,
                "duplicate_key_rows": 0,
                "start": None,
                "end": None,
                "status": "missing_archive",
            })
            continue

        for pollutant in ("PM10", "PM25", "NO2", "SO2", "O3"):
            member = resolve_member_name(archive, year, pollutant, "1g")
            if member is None:
                report_rows.append({
                    "year": year,
                    "pollutant": pollutant,
                    "file": None,
                    "rows": 0,
                    "non_null_values": 0,
                    "sensors": 0,
                    "duplicate_key_rows": 0,
                    "start": None,
                    "end": None,
                    "status": "missing_member",
                })
                continue

            frame = read_gios_wide_workbook(archive, member)
            frame["pollutant_code"] = frame["pollutant_code"].replace({
                "PM25": "PM2.5",
            })
            frame = frame[
                (frame["measurement_ts"] >= pd.Timestamp(f"{year}-01-01"))
                & (frame["measurement_ts"] < pd.Timestamp(f"{year + 1}-01-01"))
            ]
            frame["source_archive"] = archive.name
            frame = frame.merge(stations, on="station_id", how="left")
            year_dir = processed_dir / f"year={year}"
            year_dir.mkdir(parents=True, exist_ok=True)
            pollutant_name = pollutant.lower().replace(".", "")
            frame.to_parquet(
                year_dir / f"{pollutant_name}_1g.parquet",
                index=False,
            )
            report_rows.append({
                "year": year,
                "pollutant": pollutant,
                "file": f"{pollutant_name}_1g.parquet",
                "rows": len(frame),
                "non_null_values": int(frame["value"].notna().sum()),
                "sensors": int(frame["sensor_id"].nunique()),
                "duplicate_key_rows": int(frame.duplicated(
                    ["station_id", "sensor_id", "pollutant_code", "measurement_ts"],
                    keep=False,
                ).sum()),
                "start": frame["measurement_ts"].min(),
                "end": frame["measurement_ts"].max(),
                "status": "ok",
            })

    report = pd.DataFrame(report_rows)
    (PROJECT_ROOT / "results" / "tables").mkdir(parents=True, exist_ok=True)
    return pd.DataFrame(), report


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw", type=Path, default=PROJECT_ROOT / "data" / "raw" / "gios")
    parser.add_argument("--processed", type=Path, default=PROJECT_ROOT / "data" / "processed")
    parser.add_argument("--start-year", type=int, default=2015)
    parser.add_argument("--end-year", type=int, default=2024)
    args = parser.parse_args()

    stations, sensors = load_metadata(args.raw)
    _, report = build_full_dataset(
        args.raw,
        args.processed,
        args.start_year,
        args.end_year,
    )
    output = args.processed / "year=*/"
    stations.to_parquet(args.processed / "dim_station.parquet", index=False)
    sensors.to_parquet(args.processed / "dim_sensor.parquet", index=False)

    report.to_csv(
        PROJECT_ROOT / "results" / "tables" / "full_etl_report.csv",
        index=False,
        encoding="utf-8-sig",
    )
    ok_rows = report.loc[report["status"].eq("ok")]
    print(f"files_completed={len(ok_rows):,}")
    print(f"rows_written={int(ok_rows['rows'].sum()):,}")
    print(f"non_null_values={int(ok_rows['non_null_values'].sum()):,}")
    print(f"output={output}")


if __name__ == "__main__":
    main()
