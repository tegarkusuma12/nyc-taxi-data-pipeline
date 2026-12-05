import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s"
)
logger = logging.getLogger(__name__)

BASE_TRIP_URL = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{period}.parquet"
)
ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"


def load_watermark(watermark_path: Path) -> set[str]:
    if not watermark_path.exists():
        return set()
    data = json.loads(watermark_path.read_text(encoding="utf-8"))
    return set(data.get("ingested_periods", []))


def save_watermark(watermark_path: Path, periods: set[str]) -> None:
    watermark_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "ingested_periods": sorted(periods),
        "last_updated_utc": datetime.now(timezone.utc).isoformat(),
    }
    watermark_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def download_file(
    url: str, dest: Path, max_retries: int = 3, timeout: int = 60
) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 0:
        logger.info("SKIP (sudah ada): %s", dest)
        return dest

    temp_file = dest.with_suffix(dest.suffix + ".part")
    for attempt in range(1, max_retries + 1):
        try:
            logger.info("DOWNLOAD (%d/%d): %s", attempt, max_retries, url)
            with requests.get(url, stream=True, timeout=timeout) as resp:
                resp.raise_for_status()
                with open(temp_file, "wb") as f:
                    for chunk in resp.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            f.write(chunk)
            temp_file.rename(dest)
            logger.info(
                "BERHASIL: %s (%.2f MB)", dest, dest.stat().st_size / (1024 * 1024)
            )
            return dest
        except requests.RequestException as err:
            logger.warning("Gagal percobaan %d: %s", attempt, err)
            if temp_file.exists():
                temp_file.unlink()
            if attempt == max_retries:
                raise
            time.sleep(2**attempt)
    return dest


def run_ingestion(periods: list[str], raw_dir: str = "data/raw") -> None:
    raw_path = Path(raw_dir)
    watermark_path = Path("data/metadata/watermark.json")
    ingested = load_watermark(watermark_path)

    download_file(ZONE_LOOKUP_URL, raw_path / "taxi_zone_lookup.csv")

    first_parquet = None
    for period in periods:
        dest = raw_path / f"yellow_tripdata_{period}.parquet"
        if period in ingested and dest.exists():
            logger.info(
                "Periode %s sudah tercatat di watermark, dilewati (idempotent).", period
            )
        else:
            download_file(BASE_TRIP_URL.format(period=period), dest)
            ingested.add(period)
            save_watermark(watermark_path, ingested)
        if first_parquet is None:
            first_parquet = dest

    sample_path = Path("data/sample/yellow_tripdata_sample.parquet")
    if first_parquet and first_parquet.exists() and not sample_path.exists():
        sample_path.parent.mkdir(parents=True, exist_ok=True)
        pd.read_parquet(first_parquet).head(1000).to_parquet(sample_path, index=False)
        logger.info("Sampel 1.000 baris disimpan ke %s", sample_path)


if __name__ == "__main__":
    run_ingestion(["2026-01", "2026-02", "2026-03"])
