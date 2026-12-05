import hashlib
import logging
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)


def clean_and_transform(valid_parquet: str, processed_output: str, period: str) -> Path:
    df = pd.read_parquet(valid_parquet)
    initial_rows = len(df)

    # 1. Imputasi missing value passenger_count & standardisasi tipe data
    df["passenger_count"] = df["passenger_count"].fillna(1).astype(int)
    df.loc[df["passenger_count"] <= 0, "passenger_count"] = 1

    # 2. Hitung durasi perjalanan (menit) & filter anomali ekstrem (> 3 jam)
    df["trip_duration_min"] = (
        df["tpep_dropoff_datetime"] - df["tpep_pickup_datetime"]
    ).dt.total_seconds() / 60.0

    # 3. Penandaan outlier (IQR pada total_amount)
    q1 = df["total_amount"].quantile(0.25)
    q3 = df["total_amount"].quantile(0.75)
    upper_bound = q3 + 1.5 * (q3 - q1)
    df["is_outlier"] = (df["total_amount"] > upper_bound) | (
        df["trip_duration_min"] > 180
    )

    # 4. Deduplikasi & pembuatan trip_id deterministik (idempotent)
    df = df.drop_duplicates(
        subset=[
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "PULocationID",
            "DOLocationID",
            "total_amount",
        ]
    ).copy()

    df["pickup_date"] = df["tpep_pickup_datetime"].dt.date
    df["pickup_hour"] = df["tpep_pickup_datetime"].dt.hour
    df["batch_period"] = period

    # Sesuaikan daftar kolom dengan kolom yang sebelumnya kamu pakai di key_series
    key_cols = [
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "total_amount",
    ]
    df["trip_id"] = pd.util.hash_pandas_object(df[key_cols], index=False).astype(str)
    df = df.drop_duplicates(subset=["trip_id"])

    output_path = Path(processed_output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(output_path, index=False)

    logger.info(
        "Transformasi %s | Input: %d | Output: %d | Outlier: %d",
        period,
        initial_rows,
        len(df),
        int(df["is_outlier"].sum()),
    )
    return output_path


def run_transformation(
    valid_dir: str = "data/processed/validated",
    clean_dir: str = "data/processed/cleaned",
) -> None:
    valid_files = sorted(Path(valid_dir).glob("valid_yellow_tripdata_*.parquet"))
    if not valid_files:
        logger.warning("Tidak ada file valid di %s.", valid_dir)
        return

    for valid_file in valid_files:
        period = valid_file.stem.replace("valid_yellow_tripdata_", "")
        out_file = Path(clean_dir) / f"clean_yellow_tripdata_{period}.parquet"
        clean_and_transform(
            valid_parquet=str(valid_file),
            processed_output=str(out_file),
            period=period,
        )


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )
    run_transformation()
