import json
import logging
import math
import os
import signal
import time
from datetime import date, datetime
from pathlib import Path
from typing import Iterator
from uuid import uuid4

import pyarrow.parquet as pq
from kafka import KafkaProducer

import pipeline.config as C


log = logging.getLogger("producer")
RAW_TRIPS = Path(C.DATA_DIR) / "raw" / "yellow_tripdata_2024-01.parquet"
BATCH_SIZE = int(os.getenv("STREAM_READ_BATCH_SIZE", "2000"))
MAX_EVENTS = int(os.getenv("STREAM_MAX_EVENTS", "0"))
running = True


def _json_value(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat(sep=" ") if isinstance(value, datetime) else value.isoformat()
    if hasattr(value, "item"):
        value = value.item()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def iter_trip_events(path: Path, batch_size: int = BATCH_SIZE) -> Iterator[dict]:
    parquet_file = pq.ParquetFile(path)
    for batch in parquet_file.iter_batches(batch_size=batch_size):
        for row in batch.to_pylist():
            yield row


def _stop(_signal_number, _frame):
    global running
    running = False


def run_producer() -> None:
    if not RAW_TRIPS.is_file():
        raise FileNotFoundError(f"Trip parquet file is missing: {RAW_TRIPS}")
    if BATCH_SIZE < 1:
        raise ValueError("STREAM_READ_BATCH_SIZE must be at least 1")
    if MAX_EVENTS < 0:
        raise ValueError("STREAM_MAX_EVENTS cannot be negative")

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)
    producer = KafkaProducer(
        bootstrap_servers=[host.strip() for host in C.KAFKA_BOOTSTRAP.split(",") if host.strip()],
        value_serializer=lambda event: json.dumps(
            event, default=_json_value, allow_nan=False
        ).encode("utf-8"),
        acks="all",
        retries=10,
        linger_ms=20,
        max_in_flight_requests_per_connection=1,
    )

    interval = 1.0 / C.STREAM_RATE
    sent = 0
    deadline = time.monotonic()
    log.info(
        "publishing parquet events to %s at %d events/sec (max_events=%d)",
        C.STREAM_TOPIC,
        C.STREAM_RATE,
        MAX_EVENTS,
    )
    try:
        while running and (MAX_EVENTS == 0 or sent < MAX_EVENTS):
            events_in_pass = 0
            for event in iter_trip_events(RAW_TRIPS):
                if not running or (MAX_EVENTS and sent >= MAX_EVENTS):
                    break
                event["stream_event_id"] = uuid4().hex
                producer.send(
                    C.STREAM_TOPIC,
                    event,
                    key=event["stream_event_id"].encode("ascii"),
                )
                sent += 1
                events_in_pass += 1
                deadline += interval
                delay = deadline - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                elif delay < -interval:
                    deadline = time.monotonic()
                if sent % 1000 == 0:
                    producer.flush(timeout=30)
                    log.info("published %d events", sent)
            if events_in_pass == 0:
                raise RuntimeError(f"No events were read from {RAW_TRIPS}")
            if MAX_EVENTS == 0 and running:
                log.info("reached end of parquet; replaying from the beginning")
        producer.flush(timeout=60)
        log.info("producer stopped after publishing %d events", sent)
    finally:
        producer.close(timeout=60)


if __name__ == "__main__":
    logging.basicConfig(
        level=getattr(logging, os.getenv("LOG_LEVEL", "INFO").upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        run_producer()
    except KeyboardInterrupt:
        log.info("producer interrupted")
