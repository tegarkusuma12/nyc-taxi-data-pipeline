import json
import logging
from pathlib import Path

import duckdb
from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import mean_absolute_error, r2_score, root_mean_squared_error
from sklearn.model_selection import train_test_split

logger = logging.getLogger(__name__)


def save_eda_charts(
    df_borough,
    df_hourly,
    output_path: str = "reports/eda_nyc_taxi.png",
) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(2, 2, figsize=(14, 9))
    fig.suptitle(
        "EDA NYC Yellow Taxi (Jan-Mar 2026 | Data Non-Outlier)",
        fontsize=14,
        fontweight="bold",
    )

    # Panel 1: Total perjalanan per borough (dalam ribu)
    ax1 = axes[0, 0]
    trips_k = df_borough["total_trips"] / 1000.0
    bars1 = ax1.bar(df_borough["borough"], trips_k, color="#2b6cb0")
    ax1.set_title("Total Perjalanan per Borough (Ribu)")
    ax1.set_ylabel("Jumlah Perjalanan (Ribu)")
    ax1.tick_params(axis="x", rotation=25)
    for bar in bars1:
        val = bar.get_height()
        ax1.text(
            bar.get_x() + bar.get_width() / 2,
            val,
            f"{val:,.0f}k",
            ha="center",
            va="bottom",
            fontsize=8,
        )

    # Panel 2: Rata-rata tarif per borough
    ax2 = axes[0, 1]
    bars2 = ax2.bar(
        df_borough["borough"],
        df_borough["avg_total_amount"],
        color="#dd6b20",
    )
    ax2.set_title("Rata-Rata Total Tarif per Borough (USD)")
    ax2.set_ylabel("Rata-Rata Tarif ($)")
    ax2.tick_params(axis="x", rotation=25)
    for bar in bars2:
        val = bar.get_height()
        ax2.text(
            bar.get_x() + bar.get_width() / 2,
            val,
            f"${val:.2f}",
            ha="center",
            va="bottom",
            fontsize=8,
        )

    # Panel 3: Pola permintaan perjalanan per jam
    ax3 = axes[1, 0]
    ax3.plot(
        df_hourly["pickup_hour"],
        df_hourly["total_trips"] / 1000.0,
        marker="o",
        color="#2f855a",
        linewidth=2,
    )
    ax3.set_title("Pola Permintaan Perjalanan per Jam (0-23)")
    ax3.set_xlabel("Jam Penjemputan (pickup_hour)")
    ax3.set_ylabel("Jumlah Perjalanan (Ribu)")
    ax3.set_xticks(range(0, 24, 2))
    ax3.grid(True, linestyle="--", alpha=0.5)

    # Panel 4: Rata-rata tarif per jam
    ax4 = axes[1, 1]
    ax4.plot(
        df_hourly["pickup_hour"],
        df_hourly["avg_total_amount"],
        marker="s",
        color="#805ad5",
        linewidth=2,
    )
    ax4.set_title("Rata-Rata Total Tarif per Jam (0-23)")
    ax4.set_xlabel("Jam Penjemputan (pickup_hour)")
    ax4.set_ylabel("Rata-Rata Tarif ($)")
    ax4.set_xticks(range(0, 24, 2))
    ax4.grid(True, linestyle="--", alpha=0.5)

    plt.tight_layout(rect=[0, 0, 1, 0.96])
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=150)
    plt.close(fig)
    logger.info("Grafik EDA disimpan ke %s", output_path)


def run_analytics(
    duckdb_path: str = "data/processed/nyc_taxi.duckdb",
    output_json: str = "reports/analytics_summary.json",
    output_chart: str = "reports/eda_nyc_taxi.png",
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

        df_hourly = con.execute(
            """
            SELECT
                pickup_hour,
                COUNT(*) AS total_trips,
                ROUND(AVG(total_amount), 2) AS avg_total_amount,
                ROUND(AVG(trip_distance), 2) AS avg_distance
            FROM fact_trips
            WHERE is_outlier = FALSE
            GROUP BY pickup_hour
            ORDER BY pickup_hour
            """
        ).df()

        df_model = con.execute(
            """
            SELECT
                trip_distance,
                trip_duration_min,
                pickup_hour,
                passenger_count,
                pickup_location_id,
                dropoff_location_id,
                total_amount
            FROM fact_trips
            WHERE is_outlier = FALSE
            USING SAMPLE 50000 ROWS
            """
        ).df()

    save_eda_charts(df_borough, df_hourly, output_path=output_chart)

    X = df_model.drop(columns=["total_amount"])
    y = df_model["total_amount"]
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42
    )

    model = RandomForestRegressor(
        n_estimators=50,
        max_depth=12,
        random_state=42,
        n_jobs=-1,
    )
    model.fit(X_train, y_train)
    preds = model.predict(X_test)

    summary = {
        "source_tables": ["fact_trips", "dim_zone"],
        "eda_chart": output_chart,
        "borough_summary": df_borough.to_dict(orient="records"),
        "hourly_summary": df_hourly.to_dict(orient="records"),
        "model_metrics": {
            "model": "RandomForestRegressor",
            "mae": round(float(mean_absolute_error(y_test, preds)), 3),
            "rmse": round(float(root_mean_squared_error(y_test, preds)), 3),
            "r2_score": round(float(r2_score(y_test, preds)), 4),
        },
    }

    Path(output_json).parent.mkdir(parents=True, exist_ok=True)
    Path(output_json).write_text(
        json.dumps(summary, indent=2, allow_nan=False),
        encoding="utf-8",
    )
    logger.info("Analisis selesai. Metrik model: %s", summary["model_metrics"])
    return summary


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )
    run_analytics()
