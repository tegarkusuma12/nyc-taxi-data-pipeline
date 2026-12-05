import logging
from pathlib import Path

import duckdb
import pandas as pd

logger = logging.getLogger(__name__)


def load_star_schema(
    processed_parquet: str,
    zone_csv: str = "data/raw/taxi_zone_lookup.csv",
    duckdb_path: str = "data/processed/nyc_taxi.duckdb",
    ddl_path: str = "sql/star_schema.sql",
) -> None:
    Path(duckdb_path).parent.mkdir(parents=True, exist_ok=True)
    df = pd.read_parquet(processed_parquet)
    df_zone = pd.read_csv(zone_csv)

    with duckdb.connect(duckdb_path) as con:
        con.execute(Path(ddl_path).read_text(encoding="utf-8"))
        con.register("stg_trips", df)
        con.register("stg_zone", df_zone)

        con.execute(
            """
            INSERT OR REPLACE INTO dim_zone
            SELECT LocationID, Borough, Zone, service_zone FROM stg_zone
        """
        )

        con.execute(
            """
            INSERT OR REPLACE INTO dim_payment VALUES
            (1, 'Credit card'), (2, 'Cash'), (3, 'No charge'),
            (4, 'Dispute'), (5, 'Unknown'), (6, 'Voided trip')
        """
        )

        con.execute(
            """
            INSERT OR IGNORE INTO dim_date
            SELECT DISTINCT
                CAST(strftime(tpep_pickup_datetime, '%Y%m%d') AS INTEGER) AS date_key,
                CAST(tpep_pickup_datetime AS DATE) AS full_date,
                YEAR(tpep_pickup_datetime),
                MONTH(tpep_pickup_datetime),
                DAY(tpep_pickup_datetime),
                DAYOFWEEK(tpep_pickup_datetime)
            FROM stg_trips
        """
        )

        con.execute(
            """
            INSERT OR REPLACE INTO fact_trips
            SELECT
                trip_id,
                CAST(strftime(tpep_pickup_datetime, '%Y%m%d') AS INTEGER) AS date_key,
                CAST(PULocationID AS INTEGER),
                CAST(DOLocationID AS INTEGER),
                CAST(payment_type AS INTEGER),
                pickup_hour,
                passenger_count,
                trip_distance,
                trip_duration_min,
                fare_amount,
                tip_amount,
                total_amount,
                is_outlier,
                batch_period
            FROM stg_trips
        """
        )

        total = con.execute("SELECT COUNT(*) FROM fact_trips").fetchone()[0]
        logger.info(
            "Load %s selesai. Total baris di fact_trips: %d",
            Path(processed_parquet).name,
            total,
        )


def run_modeling(clean_dir: str = "data/processed/cleaned") -> None:
    for clean_file in sorted(Path(clean_dir).glob("clean_yellow_tripdata_*.parquet")):
        load_star_schema(processed_parquet=str(clean_file))


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s"
    )
    run_modeling()
