import pandas as pd

from src.transformation.transform_nyc_taxi import clean_and_transform


def test_clean_and_transform_imputes_and_deduplicates(tmp_path):
    df = pd.DataFrame(
        {
            "tpep_pickup_datetime": pd.to_datetime(
                ["2026-01-01 08:00:00", "2026-01-01 08:00:00"]
            ),
            "tpep_dropoff_datetime": pd.to_datetime(
                ["2026-01-01 08:20:00", "2026-01-01 08:20:00"]
            ),
            "passenger_count": [None, None],
            "trip_distance": [3.5, 3.5],
            "PULocationID": [132, 132],
            "DOLocationID": [161, 161],
            "payment_type": [1, 1],
            "fare_amount": [15.0, 15.0],
            "tip_amount": [3.0, 3.0],
            "total_amount": [20.0, 20.0],
        }
    )
    in_file = tmp_path / "valid_sample.parquet"
    out_file = tmp_path / "clean_sample.parquet"
    df.to_parquet(in_file, index=False)

    clean_and_transform(str(in_file), str(out_file), period="2026-01")
    result = pd.read_parquet(out_file)

    assert len(result) == 1
    assert result.loc[0, "passenger_count"] == 1
    assert result.loc[0, "trip_duration_min"] == 20.0
    assert result.loc[0, "batch_period"] == "2026-01"
    assert "trip_id" in result.columns
