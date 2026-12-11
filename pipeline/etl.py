import logging
import os
from typing import Dict, Tuple

from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.window import Window

import pipeline.config as C
from pipeline.validate import validate_delta_tables


log = logging.getLogger("etl")


def create_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("nyc-taxi-data-to-insight")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.default.parallelism", os.getenv("SPARK_PARALLELISM", "4"))
        .config("spark.sql.adaptive.enabled", "true")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def with_stable_row_id(df: DataFrame, table_name: str, keys: Tuple[str, ...]) -> DataFrame:
    key_struct = F.to_json(F.struct(*[F.col(key).alias(key) for key in keys]))
    return df.withColumn(
        "row_id",
        F.sha2(F.concat(F.lit(f"{table_name}|"), key_struct), 256),
    )


def _write_delta(df: DataFrame, path: str, partition_by: Tuple[str, ...] = ()) -> None:
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)


def _build_silver(raw: DataFrame, zones: DataFrame) -> Tuple[DataFrame, Dict[str, int]]:
    pickup = F.col("tpep_pickup_datetime")
    dropoff = F.col("tpep_dropoff_datetime")
    fare = F.col("fare_amount")
    distance = F.col("trip_distance")
    passengers = F.col("passenger_count")
    jan_start = F.lit("2024-01-01 00:00:00").cast("timestamp")
    feb_start = F.lit("2024-02-01 00:00:00").cast("timestamp")

    keep_rules = {
        "null_pickup_or_dropoff_time": pickup.isNotNull() & dropoff.isNotNull(),
        "fare_amount_positive": fare.isNotNull() & (fare > 0),
        "trip_distance_1_to_100": distance.isNotNull() & (distance > 0) & (distance <= 100),
        "passenger_count_1_to_6": passengers.isNotNull() & passengers.between(1, 6),
        "pickup_in_january_2024": pickup.isNotNull() & (pickup >= jan_start) & (pickup < feb_start),
        "dropoff_not_before_pickup": dropoff.isNotNull() & pickup.isNotNull() & (dropoff >= pickup),
    }

    rejection_expressions = [
        F.sum(F.when(~F.coalesce(condition, F.lit(False)), 1).otherwise(0)).alias(rule_name)
        for rule_name, condition in keep_rules.items()
    ]
    observed = raw.agg(F.count(F.lit(1)).alias("input_rows"), *rejection_expressions).first().asDict()
    row_counts = {name: int(value or 0) for name, value in observed.items()}
    log.info("bronze trip rows: %d", row_counts.pop("input_rows"))
    for rule_name, rejected in row_counts.items():
        log.info("silver rule %s rejected %d rows (rule counts may overlap)", rule_name, rejected)

    cleaned = raw
    for condition in keep_rules.values():
        cleaned = cleaned.filter(condition)

    cleaned = (
        cleaned.withColumn("pickup_date", F.to_date(pickup))
        .withColumn("pickup_hour", F.hour(pickup))
        .withColumn(
            "trip_minutes",
            (F.unix_timestamp(dropoff) - F.unix_timestamp(pickup)) / F.lit(60.0),
        )
        .withColumn(
            "tip_pct",
            F.when(fare > 0, F.coalesce(F.col("tip_amount"), F.lit(0.0)) / fare).otherwise(0.0),
        )
    )

    pickup_zones = zones.select(
        F.col("LocationID").cast("int").alias("PULocationID"),
        F.col("Zone").alias("pickup_zone"),
        F.col("Borough").alias("pickup_borough"),
    )
    dropoff_zones = zones.select(
        F.col("LocationID").cast("int").alias("DOLocationID"),
        F.col("Zone").alias("dropoff_zone"),
        F.col("Borough").alias("dropoff_borough"),
    )
    cleaned = cleaned.join(pickup_zones, on="PULocationID", how="left").join(
        dropoff_zones, on="DOLocationID", how="left"
    )
    cleaned = (
        cleaned.withColumn("pickup_zone", F.coalesce(F.col("pickup_zone"), F.lit("Unknown")))
        .withColumn("pickup_borough", F.coalesce(F.col("pickup_borough"), F.lit("Unknown")))
        .withColumn("dropoff_zone", F.coalesce(F.col("dropoff_zone"), F.lit("Unknown")))
        .withColumn("dropoff_borough", F.coalesce(F.col("dropoff_borough"), F.lit("Unknown")))
    )
    return cleaned, row_counts


def _build_gold(silver: DataFrame) -> None:
    daily = silver.groupBy("pickup_date").agg(
        F.count(F.lit(1)).alias("trips"),
        F.avg("fare_amount").alias("avg_fare"),
        F.avg("trip_distance").alias("avg_distance"),
        F.avg("tip_amount").alias("avg_tip"),
        F.sum("total_amount").alias("total_revenue"),
    )
    daily = with_stable_row_id(daily, "daily_kpis", ("pickup_date",))
    _write_delta(daily, C.GOLD_DAILY, ("pickup_date",))

    zone_daily = silver.groupBy("pickup_date", "pickup_zone", "pickup_borough").agg(
        F.count(F.lit(1)).alias("trips"),
        F.avg("fare_amount").alias("avg_fare"),
        F.sum("total_amount").alias("total_revenue"),
    ).withColumnRenamed("pickup_borough", "borough")
    zone_daily = with_stable_row_id(
        zone_daily, "zone_daily_kpis", ("pickup_date", "pickup_zone", "borough")
    )
    _write_delta(zone_daily, C.GOLD_ZONE_DAILY, ("pickup_date",))

    monthly = silver.withColumn("month", F.date_format("pickup_date", "yyyy-MM"))
    zone_monthly = monthly.groupBy("month", "pickup_zone", "pickup_borough").agg(
        F.count(F.lit(1)).alias("trips"),
        F.avg("fare_amount").alias("avg_fare"),
        F.avg("tip_pct").alias("avg_tip_pct"),
        F.sum("total_amount").alias("total_revenue"),
    ).withColumnRenamed("pickup_borough", "borough")
    zone_monthly = (
        zone_monthly.withColumn("rank_by_trips", F.row_number().over(Window.orderBy(F.desc("trips"))))
        .withColumn("rank_by_avg_fare", F.row_number().over(Window.orderBy(F.desc("avg_fare"))))
        .withColumn("rank_by_revenue", F.row_number().over(Window.orderBy(F.desc("total_revenue"))))
    )
    zone_monthly = with_stable_row_id(
        zone_monthly, "zone_monthly_kpis", ("month", "pickup_zone", "borough")
    )
    _write_delta(zone_monthly, C.GOLD_ZONE_MONTHLY)

    hourly = silver.groupBy("pickup_hour").agg(
        F.count(F.lit(1)).alias("trips"),
        F.avg("fare_amount").alias("avg_fare"),
    )
    hourly = with_stable_row_id(hourly, "hourly_demand", ("pickup_hour",))
    _write_delta(hourly, C.GOLD_HOURLY)

    borough = silver.groupBy("pickup_borough").agg(
        F.count(F.lit(1)).alias("trips"),
        F.avg("fare_amount").alias("avg_fare"),
        F.sum("total_amount").alias("total_revenue"),
    ).withColumnRenamed("pickup_borough", "borough")
    borough = with_stable_row_id(borough, "borough_kpis", ("borough",))
    _write_delta(borough, C.GOLD_BOROUGH)
    log.info("all five gold Delta tables written")


def run_etl() -> None:
    trips_path = os.path.join(C.DATA_DIR, "raw", "yellow_tripdata_2024-01.parquet")
    zones_path = os.path.join(C.DATA_DIR, "raw", "taxi_zone_lookup.csv")
    for path in (trips_path, zones_path):
        if not os.path.isfile(path):
            raise FileNotFoundError(f"Required input is missing: {path}. Run the data download step first.")

    os.makedirs(C.DELTA_DIR, exist_ok=True)
    spark = create_spark()
    try:
        raw = spark.read.parquet(trips_path)
        zones = spark.read.option("header", True).option("inferSchema", True).csv(zones_path)

        _write_delta(raw, C.BRONZE)
        _write_delta(zones, C.BRONZE_ZONES)
        log.info("bronze trip and zone tables written")

        silver, _ = _build_silver(raw, zones)
        silver_count = silver.count()
        if silver_count == 0:
            raise RuntimeError("Silver transformation produced no rows; refusing to validate or build gold.")
        _write_delta(silver, C.SILVER, ("pickup_date",))
        log.info("silver Delta written with %d rows", silver_count)

        report = validate_delta_tables()
        if not report["silver"]["success"]:
            raise RuntimeError("Great Expectations validation failed on silver; gold tables were not built.")

        _build_gold(silver)
    finally:
        spark.stop()


if __name__ == "__main__":
    run_etl()
    print("ETL done: bronze, silver, validation, and gold completed.")