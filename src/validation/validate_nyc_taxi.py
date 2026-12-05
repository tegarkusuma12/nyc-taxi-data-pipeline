import logging
from pathlib import Path
from typing import Tuple

import pandas as pd

logger = logging.getLogger(__name__)

REQUIRED_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "total_amount",
]


def validate_and_quarantine(
    raw_parquet: str,
    valid_output: str,
    quarantine_output: str,
) -> Tuple[int, int]:
    df = pd.read_parquet(raw_parquet)

    missing_cols = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing_cols:
        raise ValueError(
            f"Pelanggaran Kontrak Data - Kolom wajib hilang: {missing_cols}"
        )

    reasons = pd.Series("", index=df.index, dtype="object")

    reasons = reasons.where(df["trip_distance"] > 0, reasons + "INVALID_DISTANCE; ")
    reasons = reasons.where(df["fare_amount"] > 0, reasons + "INVALID_FARE; ")
    reasons = reasons.where(df["total_amount"] > 0, reasons + "INVALID_TOTAL; ")
    reasons = reasons.where(
        df["tpep_dropoff_datetime"] > df["tpep_pickup_datetime"],
        reasons + "DROPOFF_BEFORE_PICKUP; ",
    )
    reasons = reasons.where(
        df["PULocationID"].notna() & df["DOLocationID"].notna(),
        reasons + "NULL_LOCATION; ",
    )

    is_invalid = reasons.str.len() > 0
    df_valid = df[~is_invalid].copy()
    df_quarantine = df[is_invalid].copy()
    df_quarantine["_quarantine_reason"] = reasons[is_invalid].str.strip()

    Path(valid_output).parent.mkdir(parents=True, exist_ok=True)
    Path(quarantine_output).parent.mkdir(parents=True, exist_ok=True)
    df_valid.to_parquet(valid_output, index=False)
    df_quarantine.to_parquet(quarantine_output, index=False)

    logger.info(
        "Validasi %s | Total: %d | Valid: %d | Karantina: %d",
        Path(raw_parquet).name,
        len(df),
        len(df_valid),
        len(df_quarantine),
    )
    return len(df_valid), len(df_quarantine)


def run_validation(
    raw_dir: str = "data/raw",
    valid_dir: str = "data/processed/validated",
    quarantine_dir: str = "data/quarantine",
) -> None:
    raw_files = sorted(Path(raw_dir).glob("yellow_tripdata_*.parquet"))
    if not raw_files:
        logger.warning("Tidak ada file parquet di %s.", raw_dir)
        return

    for raw_file in raw_files:
        valid_out = Path(valid_dir) / f"valid_{raw_file.name}"
        quarantine_out = Path(quarantine_dir) / f"quarantine_{raw_file.name}"
        validate_and_quarantine(
            raw_parquet=str(raw_file),
            valid_output=str(valid_out),
            quarantine_output=str(quarantine_out),
        )


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )
    run_validation()
