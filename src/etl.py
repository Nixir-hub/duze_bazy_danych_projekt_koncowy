"""Wspólne funkcje ETL i odczytu danych GIOS."""

import hashlib
import io
from pathlib import Path
import zipfile

import pandas as pd


CANONICAL_COLUMNS = [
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


def inventory_archives(raw_dir: str | Path) -> pd.DataFrame:
    raw_dir = Path(raw_dir)
    records = []
    for path in sorted(raw_dir.glob("*")):
        records.append({
            "file_name": path.name,
            "bytes": path.stat().st_size if path.is_file() else None,
            "kind": "file" if path.is_file() else "directory",
        })
    return pd.DataFrame(records)


def canonical_measurements_schema() -> pd.DataFrame:
    return pd.DataFrame(columns=CANONICAL_COLUMNS)


def validate_canonical_frame(frame: pd.DataFrame) -> dict:
    missing_columns = sorted(set(CANONICAL_COLUMNS) - set(frame.columns))
    duplicate_count = 0
    if {"station_id", "sensor_id", "pollutant_code", "measurement_ts"} <= set(frame.columns):
        duplicate_count = int(frame.duplicated(
            ["station_id", "sensor_id", "pollutant_code", "measurement_ts"],
            keep=False,
        ).sum())

    return {
        "rows": len(frame),
        "missing_columns": missing_columns,
        "duplicate_key_rows": duplicate_count,
    }


def sha256_file(path: str | Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_manifest(raw_dir: str | Path) -> pd.DataFrame:
    raw_dir = Path(raw_dir)
    manifest = pd.read_csv(raw_dir / "manifest.csv")
    rows = []
    for row in manifest.itertuples(index=False):
        path = raw_dir / str(row.file_name)
        rows.append({
            "file_name": row.file_name,
            "exists": path.exists(),
            "actual_bytes": path.stat().st_size if path.exists() else None,
            "expected_bytes": getattr(row, "bytes", None),
            "actual_sha256": sha256_file(path) if path.exists() else None,
            "expected_sha256": getattr(row, "sha256", None),
        })
    result = pd.DataFrame(rows)
    if not result.empty:
        result["size_ok"] = result["actual_bytes"].eq(result["expected_bytes"])
        result["sha_ok"] = result["actual_sha256"].str.lower().eq(
            result["expected_sha256"].str.lower()
        )
    return result


def inventory_zip_archives(raw_dir: str | Path) -> pd.DataFrame:
    raw_dir = Path(raw_dir)
    rows = []
    for path in sorted(raw_dir.glob("*")):
        if path.suffix.lower() != ".zip":
            continue
        with zipfile.ZipFile(path) as archive:
            for member in archive.infolist():
                if member.is_dir():
                    continue
                rows.append({
                    "archive": path.name,
                    "member": member.filename,
                    "compressed_bytes": member.compress_size,
                    "uncompressed_bytes": member.file_size,
                    "extension": Path(member.filename).suffix.lower(),
                })
    return pd.DataFrame(rows)


def read_gios_wide_workbook(
    archive_path: str | Path,
    member_name: str,
) -> pd.DataFrame:
    """Przeksztalca szeroki arkusz GIOS w postac długą."""
    with zipfile.ZipFile(archive_path) as archive:
        with archive.open(member_name) as handle:
            workbook = io.BytesIO(handle.read())

    frame = pd.read_excel(workbook, engine="openpyxl", header=None)
    if frame.shape[0] < 7:
        raise ValueError(f"Nieoczekiwana struktura arkusza: {member_name}")

    labels = frame.iloc[:, 0].astype("string").fillna("")
    row_lookup = {}
    for index, label in labels.items():
        normalized = str(label).strip().lower()
        if "kod stacji" in normalized:
            row_lookup["station"] = index
        elif "wskaźnik" in normalized or "wska�nik" in normalized:
            row_lookup["pollutant"] = index
        elif "czas uśredniania" in normalized or "czas u�redniania" in normalized:
            row_lookup["averaging"] = index
        elif "jednostka" in normalized:
            row_lookup["unit"] = index
        elif "czas pomiaru" in normalized:
            row_lookup["sensor"] = index
        elif "kod stanowiska" in normalized:
            row_lookup["sensor"] = index

    first_data_row = None
    for index in range(len(frame)):
        parsed = pd.to_datetime(frame.iloc[index, 0], errors="coerce", format="mixed")
        if pd.notna(parsed):
            first_data_row = index
            break
    if first_data_row is None:
        raise ValueError(f"Nie znaleziono początku danych w arkuszu: {member_name}")

    station_codes = frame.iloc[row_lookup["station"], 1:]
    pollutant_codes = frame.iloc[row_lookup["pollutant"], 1:]
    averaging = frame.iloc[row_lookup["averaging"], 1:]
    units = (
        frame.iloc[row_lookup["unit"], 1:]
        if "unit" in row_lookup
        else pd.Series([pd.NA] * len(station_codes), index=station_codes.index)
    )
    sensor_ids = (
        frame.iloc[row_lookup["sensor"], 1:]
        if "sensor" in row_lookup
        else pd.Series([
            f"{station}-{pollutant}-{average}"
            for station, pollutant, average in zip(
                station_codes,
                pollutant_codes,
                averaging,
            )
        ], index=station_codes.index)
    )

    raw_date_values = frame.iloc[first_data_row:, 0]
    date_values = pd.to_datetime(raw_date_values, errors="coerce", format="mixed")
    values = frame.iloc[first_data_row:, 1:].copy()
    values.index = date_values

    records = values.reset_index(drop=True)
    records.insert(0, "measurement_time_raw", raw_date_values.reset_index(drop=True).astype(str))

    records = records.melt(
        id_vars="measurement_time_raw",
        var_name="column_index",
        value_name="value",
    )
    records["column_index"] = pd.to_numeric(records["column_index"], errors="coerce") - 1
    records = records.dropna(subset=["column_index"])
    records["column_index"] = records["column_index"].astype(int)

    metadata = pd.DataFrame({
        "column_index": range(len(sensor_ids)),
        "station_id": station_codes.to_numpy(),
        "sensor_id": sensor_ids.astype("string").to_numpy(),
        "pollutant_code": pollutant_codes.to_numpy(),
        "unit": units.to_numpy(),
        "averaging": averaging.to_numpy(),
    })
    records = records.merge(metadata, on="column_index", how="left")
    records = records.dropna(subset=["sensor_id"])

    records["measurement_ts"] = pd.to_datetime(
        records["measurement_time_raw"],
        errors="coerce",
        format="mixed",
    ).dt.floor("h")
    records = records.dropna(subset=["measurement_ts"])
    numeric_values = records["value"]
    if numeric_values.dtype == "object":
        numeric_values = numeric_values.astype("string").str.replace(
            ",",
            ".",
            regex=False,
        )
    records["value"] = pd.to_numeric(numeric_values, errors="coerce")
    records["source_year"] = int(Path(member_name).name[:4])
    records["source_file"] = member_name
    records["quality_flag"] = None

    return records[CANONICAL_COLUMNS + ["averaging", "column_index"]].drop(
        columns="column_index"
    )
