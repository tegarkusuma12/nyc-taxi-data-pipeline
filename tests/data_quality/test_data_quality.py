import pandas as pd
import pytest

from src.validation.validate_nyc_taxi import validate_and_quarantine


def test_validate_and_quarantine_separates_bad_rows(tmp_path):
    df = pd.DataFrame(
        {
            "tpep_pickup_datetime": pd.to_datetime(
                ["2026-01-01 08:00:00", "2026-01-01 09:00:00"]
            ),
            "tpep_dropoff_datetime": pd.to_datetime(
                ["2026-01-01 08:15:00", "2026-01-01 08:50:00"]
            ),
            "passenger_count": [1, 2],
            "trip_distance": [2.5, -1.0],
            "PULocationID": [100, 100],
            "DOLocationID": [101, 101],
            "payment_type": [1, 2],
            "fare_amount": [12.0, -5.0],
            "tip_amount": [2.0, 0.0],
            "total_amount": [15.0, -5.0],
        }
    )
    raw_file = tmp_path / "raw.parquet"
    valid_file = tmp_path / "valid.parquet"
    quarantine_file = tmp_path / "quarantine.parquet"
    df.to_parquet(raw_file, index=False)

    valid_cnt, quarantine_cnt = validate_and_quarantine(
        str(raw_file), str(valid_file), str(quarantine_file)
    )
    q_df = pd.read_parquet(quarantine_file)

    assert valid_cnt == 1
    assert quarantine_cnt == 1
    assert "INVALID_DISTANCE" in q_df.loc[0, "_quarantine_reason"]
    assert "DROPOFF_BEFORE_PICKUP" in q_df.loc[0, "_quarantine_reason"]


def test_validate_raises_on_missing_required_column(tmp_path):
    df = pd.DataFrame({"trip_distance": [2.0]})
    raw_file = tmp_path / "broken.parquet"
    df.to_parquet(raw_file, index=False)

    with pytest.raises(ValueError, match="Pelanggaran Kontrak Data"):
        validate_and_quarantine(
            str(raw_file),
            str(tmp_path / "v.parquet"),
            str(tmp_path / "q.parquet"),
        )
