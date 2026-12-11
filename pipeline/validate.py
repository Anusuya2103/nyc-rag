import json
import logging
import os
from typing import Any, Dict

import great_expectations as gx
from deltalake import DeltaTable

import pipeline.config as C


log = logging.getLogger("validate")
SAMPLE_ROWS = 5000
KNOWN_BOROUGHS = [
    "Manhattan",
    "Brooklyn",
    "Queens",
    "Bronx",
    "Staten Island",
    "EWR",
    "Unknown",
    "N/A",
]
REQUIRED_SILVER_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "fare_amount",
    "trip_distance",
    "passenger_count",
    "pickup_date",
    "pickup_hour",
    "trip_minutes",
    "tip_pct",
    "pickup_zone",
    "pickup_borough",
    "dropoff_zone",
    "dropoff_borough",
]


def _sample_delta(path: str):
    delta_table = DeltaTable(path)
    arrow_sample = delta_table.to_pyarrow_dataset().head(SAMPLE_ROWS)
    return arrow_sample.to_pandas()


def _statistics_dict(statistics: Any):
    if hasattr(statistics, "to_json_dict"):
        return statistics.to_json_dict()
    if hasattr(statistics, "to_dict"):
        return statistics.to_dict()
    return str(statistics)


def _run_suite(context, frame, name: str, include_silver_checks: bool) -> Dict[str, Any]:
    data_source = context.data_sources.add_pandas(f"pandas_{name}")
    asset = data_source.add_dataframe_asset(f"{name}_dataframe")
    batch_definition = asset.add_batch_definition_whole_dataframe("whole_dataframe")
    batch_definition.get_batch(batch_parameters={"dataframe": frame})

    suite = gx.ExpectationSuite(name=f"{name}_suite")
    for column in ("tpep_pickup_datetime", "PULocationID", "fare_amount"):
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToNotBeNull(column=column)
        )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="fare_amount", min_value=0, max_value=500
        )
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="trip_distance", min_value=0, max_value=100
        )
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="passenger_count", min_value=1, max_value=6
        )
    )
    if include_silver_checks:
        for column in REQUIRED_SILVER_COLUMNS:
            suite.add_expectation(gx.expectations.ExpectColumnToExist(column=column))
        for column in ("pickup_borough", "dropoff_borough"):
            suite.add_expectation(
                gx.expectations.ExpectColumnValuesToBeInSet(
                    column=column, value_set=KNOWN_BOROUGHS
                )
            )

    context.suites.add(suite)
    validation_definition = context.validation_definitions.add(
        gx.ValidationDefinition(name=f"{name}_validation", data=batch_definition, suite=suite)
    )
    result = validation_definition.run(batch_parameters={"dataframe": frame})
    return {
        "success": bool(result.success),
        "sample_rows": int(len(frame)),
        "statistics": _statistics_dict(result.statistics),
    }


def validate_delta_tables(
    silver_path: str = C.SILVER,
    bronze_path: str = C.BRONZE,
    report_path: str = C.GE_REPORT,
) -> Dict[str, Any]:
    """Validate bounded Delta samples and write the quality report before returning."""
    silver_frame = _sample_delta(silver_path)
    if silver_frame.empty:
        raise ValueError(f"Silver Delta table is empty: {silver_path}")

    bronze_frame = _sample_delta(bronze_path)
    context = gx.get_context()
    silver_result = _run_suite(context, silver_frame, "silver", include_silver_checks=True)
    try:
        bronze_result = _run_suite(context, bronze_frame, "bronze_sample", include_silver_checks=False)
    except Exception as exc:
        log.info("bronze sample checks reported expected failures: %s", exc)
        bronze_result = {
            "success": False,
            "sample_rows": int(len(bronze_frame)),
            "error": str(exc),
        }

    report = {"silver": silver_result, "bronze_sample": bronze_result}
    os.makedirs(os.path.dirname(os.path.abspath(report_path)), exist_ok=True)
    temporary_path = f"{report_path}.tmp"
    with open(temporary_path, "w", encoding="utf-8") as report_file:
        json.dump(report, report_file, indent=2, default=str)
    os.replace(temporary_path, report_path)

    log.info("Great Expectations silver sample passed: %s", silver_result["success"])
    log.info("Great Expectations bronze sample passed: %s", bronze_result["success"])
    if not silver_result["success"]:
        raise RuntimeError(f"Great Expectations validation failed; see {report_path}")
    if bronze_result["success"]:
        log.warning("Bronze sample unexpectedly passed all configured basic checks")
    return report


if __name__ == "__main__":
    quality_report = validate_delta_tables()
    print(json.dumps(quality_report, indent=2, default=str))