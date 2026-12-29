from __future__ import annotations

from pathlib import Path
import glob

import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns


ROOT = Path(__file__).resolve().parent.parent
TABLES = ROOT / "results" / "tables"
FIGURES = ROOT / "results" / "figures"
TABLES.mkdir(parents=True, exist_ok=True)
FIGURES.mkdir(parents=True, exist_ok=True)
sns.set_theme(style="whitegrid")


def consolidate_spark(name: str) -> pd.DataFrame:
    folder = TABLES / f"spark_{name}"
    files = sorted(folder.glob("part-*.csv"))
    return pd.concat([pd.read_csv(file) for file in files], ignore_index=True)


task_names = [
    "q1_daily",
    "q1_monthly",
    "q2_annual",
    "q3_seasonal",
    "q4_moving_30d",
]

spark_frames = {}
postgres_frames = {}
comparisons = []

for name in task_names:
    spark_frame = consolidate_spark(name)
    spark_output = TABLES / f"spark_{name}.csv"
    spark_frame.to_csv(spark_output, index=False)
    spark_frames[name] = spark_frame

    postgres_name = "q4_moving_30d" if name == "q4_moving_30d" else name
    postgres_output = TABLES / f"postgres_{postgres_name}.csv"
    if postgres_output.exists():
        postgres_frame = pd.read_csv(postgres_output)
    else:
        continue
    postgres_frames[name] = postgres_frame

    key_columns = {
        "q1_daily": ["station_id", "sensor_id", "pollutant_code", "measurement_date"],
        "q1_monthly": ["station_id", "sensor_id", "pollutant_code", "measurement_month"],
        "q2_annual": ["station_id", "sensor_id", "pollutant_code", "measurement_year"],
        "q3_seasonal": [
            "station_id", "sensor_id", "pollutant_code",
            "measurement_year", "measurement_month",
        ],
        "q4_moving_30d": [
            "station_id", "sensor_id", "pollutant_code", "measurement_date",
        ],
    }[name]

    value_column = {
        "q1_daily": "average_value",
        "q1_monthly": "average_value",
        "q2_annual": "average_value",
        "q3_seasonal": "average_value",
        "q4_moving_30d": "moving_average_30d",
    }[name]

    left = postgres_frame[key_columns + [value_column]].copy()
    right = spark_frame[key_columns + [value_column]].copy()
    for frame in (left, right):
        for column in key_columns:
            if pd.api.types.is_object_dtype(frame[column]):
                frame[column] = frame[column].astype("string").str.strip()
        if "measurement_date" in key_columns:
            frame["measurement_date"] = pd.to_datetime(
                frame["measurement_date"],
                errors="coerce",
                format="mixed",
            ).dt.date.astype("string")
    merged = left.merge(
        right,
        on=key_columns,
        how="outer",
        suffixes=("_postgres", "_spark"),
        indicator=True,
    )
    left_values = pd.to_numeric(merged[f"{value_column}_postgres"], errors="coerce")
    right_values = pd.to_numeric(merged[f"{value_column}_spark"], errors="coerce")
    difference = (left_values - right_values).abs()
    comparisons.append({
        "task": name,
        "postgres_rows": len(postgres_frame),
        "spark_rows": len(spark_frame),
        "outer_join_rows": len(merged),
        "missing_in_postgres": int((merged["_merge"] == "right_only").sum()),
        "missing_in_spark": int((merged["_merge"] == "left_only").sum()),
        "max_absolute_difference": float(difference.max()),
    })

pd.DataFrame(comparisons).to_csv(
    TABLES / "q1_q4_result_comparison.csv",
    index=False,
)

annual = postgres_frames["q2_annual"].copy()
national_annual = (
    annual.groupby(["measurement_year", "pollutant_code"], as_index=False)
    .agg(
        average_value=("average_value", "mean"),
        observation_count=("observation_count", "sum"),
    )
)
national_annual.to_csv(TABLES / "national_annual_trends.csv", index=False)

fig, ax = plt.subplots(figsize=(12, 7))
for pollutant, frame in national_annual.groupby("pollutant_code"):
    ax.plot(
        frame["measurement_year"],
        frame["average_value"],
        marker="o",
        label=pollutant,
    )
ax.set(title="Średnie roczne zanieczyszczeń — średnia między seriami stacyjno-sensorowymi",
       xlabel="Rok", ylabel="Średnia stężenia")
ax.legend()
fig.tight_layout()
fig.savefig(FIGURES / "trend_roczny.png", dpi=180)
plt.close(fig)

seasonal = postgres_frames["q3_seasonal"].copy()
seasonal_profile = (
    seasonal.groupby(["pollutant_code", "measurement_month"], as_index=False)
    .agg(average_value=("average_value", "mean"), observation_count=("observation_count", "sum"))
)
seasonal_profile.to_csv(TABLES / "national_seasonal_profile.csv", index=False)

fig, ax = plt.subplots(figsize=(12, 7))
for pollutant, frame in seasonal_profile.groupby("pollutant_code"):
    ax.plot(
        frame["measurement_month"],
        frame["average_value"],
        marker="o",
        label=pollutant,
    )
ax.set(title="Średni profil sezonowy 2015-2024",
       xlabel="Miesiąc", ylabel="Średnia stężenia")
ax.set_xticks(range(1, 13))
ax.legend()
fig.tight_layout()
fig.savefig(FIGURES / "profil_sezonowy.png", dpi=180)
plt.close(fig)

heatmap = (
    seasonal_profile.assign(
        pollutant_code=seasonal_profile["pollutant_code"].astype(str)
    )
)
heatmap.to_csv(TABLES / "heatmap_rok_miesiac.csv", index=False)

for pollutant in ["PM10", "PM2.5", "NO2", "SO2", "O3"]:
    subset = seasonal[
        seasonal["pollutant_code"].eq(pollutant)
    ]
    pivot = subset.pivot_table(
        index="measurement_year",
        columns="measurement_month",
        values="average_value",
        aggfunc="mean",
    )
    if pivot.empty:
        continue
    fig, ax = plt.subplots(figsize=(12, 7))
    sns.heatmap(pivot, cmap="viridis", annot=False, ax=ax)
    ax.set(title=f"Heatmapa rok × miesiąc: {pollutant}",
           xlabel="Miesiąc", ylabel="Rok")
    fig.tight_layout()
    fig.savefig(FIGURES / f"heatmapa_{pollutant.lower().replace('.', '')}.png", dpi=180)
    plt.close(fig)

print(pd.DataFrame(comparisons).to_string(index=False))
