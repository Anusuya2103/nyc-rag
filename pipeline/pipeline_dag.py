import logging
import os
import shutil
from pathlib import Path
from urllib.request import urlopen

import pipeline.config as C


log = logging.getLogger("dag")


def _download_if_missing(url: str, destination: str) -> None:
    destination_path = Path(destination)
    destination_path.parent.mkdir(parents=True, exist_ok=True)
    if destination_path.is_file() and destination_path.stat().st_size > 0:
        log.info("input already present: %s", destination_path)
        return

    temporary_path = destination_path.with_suffix(destination_path.suffix + ".part")
    try:
        log.info("downloading %s", destination_path.name)
        with urlopen(url, timeout=60) as response, temporary_path.open("wb") as output_file:
            shutil.copyfileobj(response, output_file)
        if temporary_path.stat().st_size == 0:
            raise RuntimeError(f"Download returned an empty file: {url}")
        os.replace(temporary_path, destination_path)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        log.exception("failed to download %s", url)
        raise


def run_pipeline() -> None:
    from pipeline.etl import run_etl
    from pipeline.index import index_gold_tables

    raw_directory = Path(C.DATA_DIR) / "raw"
    _download_if_missing(
        C.TRIP_DATA_URL,
        str(raw_directory / "yellow_tripdata_2024-01.parquet"),
    )
    _download_if_missing(
        C.ZONES_DATA_URL,
        str(raw_directory / "taxi_zone_lookup.csv"),
    )

    log.info("starting bronze -> silver -> validation -> gold")
    run_etl()
    log.info("starting idempotent Gold-to-Qdrant indexing")
    indexed_rows = index_gold_tables()
    log.info("pipeline complete: Gold tables validated and %d rows indexed", indexed_rows)


if __name__ == "__main__":
    run_pipeline()