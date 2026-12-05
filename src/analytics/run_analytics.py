import json
import logging
from pathlib import Path

import duckdb
from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import mean_absolute_error, r2_score, root_mean_squared_error
from sklearn.model_selection import train_test_split

logger = logging.getLogger(__name__)


def run_analytics(
    duckdb_path: str = "data/processed/nyc_taxi.duckdb",
    output_json: str = "reports/analytics_summary.json",
) -> dict:
    if not Path(duckdb_path).exists():
        raise FileNotFoundError(
            f"Database DuckDB tidak ditemukan di '{duckdb_path}'. "
            "Jalankan 'python -m src.modeling.load_star_schema' terlebih dahulu."
        )

    with duckdb.connect(duckdb_path, read_only=True) as con:
        df_borough = con.execute(
            """
            SELECT
                COALESCE(z.borough, 'Outside of NYC') AS borough,
                COUNT(*) AS total_trips,
                ROUND(AVG(f.total_amount), 2) AS avg_total_amount,
                ROUND(AVG(f.trip_distance), 2) AS avg_distance
            FROM fact_trips f
            LEFT JOIN dim_zone z ON f.pickup_location_id = z.location_id
            WHERE f.is_outlier = FALSE
            GROUP BY COALESCE(z.borough, 'Outside of NYC')
            ORDER BY total_trips DESC
        """
        ).df()

        df_model = con.execute(
            """
            SELECT trip_distance, trip_duration_min, pickup_hour,
                   passenger_count, pickup_location_id, dropoff_location_id, total_amount
            FROM fact_trips
            WHERE is_outlier = FALSE
            USING SAMPLE 50000 ROWS
        """
        ).df()

    X = df_model.drop(columns=["total_amount"])
    y = df_model["total_amount"]
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42
    )

    model = RandomForestRegressor(
        n_estimators=50, max_depth=12, random_state=42, n_jobs=-1
    )
    model.fit(X_train, y_train)
    preds = model.predict(X_test)

    summary = {
        "source_tables": ["fact_trips", "dim_zone"],
        "borough_summary": df_borough.to_dict(orient="records"),
        "model_metrics": {
            "model": "RandomForestRegressor",
            "mae": round(float(mean_absolute_error(y_test, preds)), 3),
            "rmse": round(float(root_mean_squared_error(y_test, preds)), 3),
            "r2_score": round(float(r2_score(y_test, preds)), 4),
        },
    }

    Path(output_json).parent.mkdir(parents=True, exist_ok=True)
    Path(output_json).write_text(json.dumps(summary, indent=2), encoding="utf-8")
    logger.info("Analisis selesai. Metrik model: %s", summary["model_metrics"])
    return summary


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s"
    )
    run_analytics()
