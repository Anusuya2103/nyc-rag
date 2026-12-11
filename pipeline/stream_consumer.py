import json
import logging
import os
import signal
import time
from typing import Dict, Iterable, List

from delta.tables import DeltaTable as SparkDeltaTable
from kafka import KafkaConsumer
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType
from pyspark.sql.window import Window

import pipeline.config as C
from pipeline.etl import _build_silver, create_spark, with_stable_row_id
from pipeline.index import upsert_rows


log = logging.getLogger("consumer")
BATCH_SIZE = int(os.getenv("STREAM_BATCH_SIZE", "128"))
POLL_TIMEOUT_MS = int(os.getenv("STREAM_POLL_TIMEOUT_MS", "1000"))
running = True
KNOWN_BOROUGHS = ("Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island", "EWR", "Unknown", "N/A")


def _stop(_signal_number, _frame):
    global running
    running = False


def _event_dataframe(spark: SparkSession, events: List[Dict]) -> DataFrame:
    base = spark.read.format("delta").load(C.BRONZE)
    schema = base.schema
    if "stream_event_id" not in schema.names:
        schema = StructType(list(schema.fields) + [StructField("stream_event_id", StringType(), True)])
    json_rows = [json.dumps(event, default=str, allow_nan=False) for event in events]
    event_rdd = spark.sparkContext.parallelize(json_rows, min(4, len(json_rows)))
    return spark.read.schema(schema).json(event_rdd)


def _validate_silver_batch(frame: DataFrame) -> None:
    required = {
        "tpep_pickup_datetime",
        "PULocationID",
        "fare_amount",
        "trip_distance",
        "passenger_count",
        "pickup_date",
        "pickup_zone",
        "pickup_borough",
        "dropoff_borough",
    }
    missing = required.difference(frame.columns)
    if missing:
        raise ValueError(f"Streaming Silver batch is missing columns: {sorted(missing)}")

    invalid = (
        F.col("tpep_pickup_datetime").isNull()
        | F.col("PULocationID").isNull()
        | F.col("fare_amount").isNull()
        | (F.col("fare_amount") < 0)
        | (F.col("fare_amount") > 500)
        | (F.col("trip_distance") < 0)
        | (F.col("trip_distance") > 100)
        | (~F.col("passenger_count").between(1, 6))
        | (~F.col("pickup_borough").isin(*KNOWN_BOROUGHS))
        | (~F.col("dropoff_borough").isin(*KNOWN_BOROUGHS))
    )
    if frame.filter(invalid).limit(1).count():
        raise ValueError("Streaming Silver micro-batch failed GE-style schema/range/set checks")


def _merge_gold(spark: SparkSession, frame: DataFrame, path: str) -> None:
    if frame.limit(1).count() == 0:
        return
    if SparkDeltaTable.isDeltaTable(spark, path):
        target = SparkDeltaTable.forPath(spark, path)
        (
            target.alias("target")
            .merge(frame.alias("updates"), "target.row_id = updates.row_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        frame.write.format("delta").mode("overwrite").save(path)


def _refresh_affected_gold(spark: SparkSession, incoming_silver: DataFrame) -> Dict[str, DataFrame]:
    affected_dates = [row[0] for row in incoming_silver.select("pickup_date").distinct().collect()]
    affected_hours = [row[0] for row in incoming_silver.select("pickup_hour").distinct().collect()]
    affected_boroughs = [row[0] for row in incoming_silver.select("pickup_borough").distinct().collect()]
    if not affected_dates:
        return {}

    affected_months = sorted({value.strftime("%Y-%m") for value in affected_dates})
    all_silver = spark.read.format("delta").load(C.SILVER)
    date_slice = all_silver.filter(F.col("pickup_date").isin(affected_dates))
    daily = date_slice.groupBy("pickup_date").agg(
        F.count(F.lit(1)).alias("trips"),
        F.avg("fare_amount").alias("avg_fare"),
        F.avg("trip_distance").alias("avg_distance"),
        F.avg("tip_amount").alias("avg_tip"),
        F.sum("total_amount").alias("total_revenue"),
    )
    daily = with_stable_row_id(daily, "daily_kpis", ("pickup_date",))
    _merge_gold(spark, daily, C.GOLD_DAILY)

    zone_daily = date_slice.groupBy("pickup_date", "pickup_zone", "pickup_borough").agg(
        F.count(F.lit(1)).alias("trips"),
        F.avg("fare_amount").alias("avg_fare"),
        F.sum("total_amount").alias("total_revenue"),
    ).withColumnRenamed("pickup_borough", "borough")
    zone_daily = with_stable_row_id(
        zone_daily, "zone_daily_kpis", ("pickup_date", "pickup_zone", "borough")
    )
    _merge_gold(spark, zone_daily, C.GOLD_ZONE_DAILY)

    month_slice = all_silver.filter(
        F.date_format("pickup_date", "yyyy-MM").isin(affected_months)
    ).withColumn("month", F.date_format("pickup_date", "yyyy-MM"))
    zone_monthly = month_slice.groupBy("month", "pickup_zone", "pickup_borough").agg(
        F.count(F.lit(1)).alias("trips"),
        F.avg("fare_amount").alias("avg_fare"),
        F.avg("tip_pct").alias("avg_tip_pct"),
        F.sum("total_amount").alias("total_revenue"),
    ).withColumnRenamed("pickup_borough", "borough")
    zone_monthly = (
        zone_monthly.withColumn(
            "rank_by_trips",
            F.row_number().over(Window.partitionBy("month").orderBy(F.desc("trips"))),
        )
        .withColumn(
            "rank_by_avg_fare",
            F.row_number().over(Window.partitionBy("month").orderBy(F.desc("avg_fare"))),
        )
        .withColumn(
            "rank_by_revenue",
            F.row_number().over(Window.partitionBy("month").orderBy(F.desc("total_revenue"))),
        )
    )
    zone_monthly = with_stable_row_id(
        zone_monthly, "zone_monthly_kpis", ("month", "pickup_zone", "borough")
    )
    _merge_gold(spark, zone_monthly, C.GOLD_ZONE_MONTHLY)

    hourly = all_silver.filter(F.col("pickup_hour").isin(affected_hours)).groupBy("pickup_hour").agg(
        F.count(F.lit(1)).alias("trips"),
        F.avg("fare_amount").alias("avg_fare"),
    )
    hourly = with_stable_row_id(hourly, "hourly_demand", ("pickup_hour",))
    _merge_gold(spark, hourly, C.GOLD_HOURLY)

    borough = all_silver.filter(F.col("pickup_borough").isin(affected_boroughs)).groupBy(
        "pickup_borough"
    ).agg(
        F.count(F.lit(1)).alias("trips"),
        F.avg("fare_amount").alias("avg_fare"),
        F.sum("total_amount").alias("total_revenue"),
    ).withColumnRenamed("pickup_borough", "borough")
    borough = with_stable_row_id(borough, "borough_kpis", ("borough",))
    _merge_gold(spark, borough, C.GOLD_BOROUGH)

    return {
        "gold.daily_kpis": daily,
        "gold.zone_daily_kpis": zone_daily,
        "gold.zone_monthly_kpis": zone_monthly,
        "gold.hourly_demand": hourly,
        "gold.borough_kpis": borough,
    }


def process_batch(spark: SparkSession, events: List[Dict]) -> int:
    if not events:
        return 0
    bronze_path = os.path.join(C.BRONZE, "_delta_log")
    zones_path = os.path.join(C.BRONZE_ZONES, "_delta_log")
    if not os.path.isdir(bronze_path) or not os.path.isdir(zones_path):
        raise RuntimeError("Run the batch ETL before streaming so Bronze and zone Delta tables exist")

    raw_batch = _event_dataframe(spark, events)
    raw_batch.write.format("delta").mode("append").option("mergeSchema", "true").save(C.BRONZE)
    zones = spark.read.format("delta").load(C.BRONZE_ZONES)
    silver_batch, _ = _build_silver(raw_batch, zones)
    silver_count = silver_batch.count()
    if silver_count == 0:
        log.info("micro-batch contained %d raw events and no valid January trips", len(events))
        return 0

    _validate_silver_batch(silver_batch)
    silver_batch.write.format("delta").mode("append").option("mergeSchema", "true").partitionBy(
        "pickup_date"
    ).save(C.SILVER)
    changed = _refresh_affected_gold(spark, silver_batch)
    for table, frame in changed.items():
        if table == "gold.zone_daily_kpis":
            continue
        rows = [row.asDict(recursive=True) for row in frame.collect()]
        upsert_rows(table, rows)

    log.info("processed micro-batch: %d events, %d valid trips", len(events), silver_count)
    return silver_count


def run_consumer() -> None:
    if BATCH_SIZE < 1 or POLL_TIMEOUT_MS < 1:
        raise ValueError("STREAM_BATCH_SIZE and STREAM_POLL_TIMEOUT_MS must be positive")
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)
    consumer = KafkaConsumer(
        C.STREAM_TOPIC,
        bootstrap_servers=[host.strip() for host in C.KAFKA_BOOTSTRAP.split(",") if host.strip()],
        group_id=os.getenv("STREAM_GROUP_ID", "nyc-taxi-stream-consumer"),
        auto_offset_reset=os.getenv("STREAM_OFFSET_RESET", "latest"),
        enable_auto_commit=False,
        value_deserializer=lambda payload: json.loads(payload.decode("utf-8")),
        max_poll_records=BATCH_SIZE,
    )
    spark = create_spark()
    log.info("consuming topic %s in micro-batches of %d", C.STREAM_TOPIC, BATCH_SIZE)
    try:
        while running:
            polled = consumer.poll(timeout_ms=POLL_TIMEOUT_MS, max_records=BATCH_SIZE)
            events = [message.value for messages in polled.values() for message in messages]
            if not events:
                continue
            process_batch(spark, events)
            consumer.commit()
    finally:
        consumer.close()
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(
        level=getattr(logging, os.getenv("LOG_LEVEL", "INFO").upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        run_consumer()
    except KeyboardInterrupt:
        log.info("consumer interrupted")