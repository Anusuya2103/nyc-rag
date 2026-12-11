import logging
import re
from datetime import date
from typing import Dict, Iterable, Tuple

import duckdb
from deltalake import DeltaTable

import pipeline.config as C


log = logging.getLogger("sql_tools")

GOLD_TABLES = {
    "daily_kpis": C.GOLD_DAILY,
    "zone_daily_kpis": C.GOLD_ZONE_DAILY,
    "zone_monthly_kpis": C.GOLD_ZONE_MONTHLY,
    "hourly_demand": C.GOLD_HOURLY,
    "borough_kpis": C.GOLD_BOROUGH,
}

_ZONE_COLUMNS = "pickup_zone, borough, trips, avg_fare, total_revenue, row_id"
_TEMPLATES = {
    "top_zones_trips": (
        f"SELECT {_ZONE_COLUMNS} FROM zone_monthly_kpis "
        "ORDER BY trips DESC, pickup_zone LIMIT ?"
    ),
    "top_zones_fare": (
        f"SELECT {_ZONE_COLUMNS} FROM zone_monthly_kpis "
        "ORDER BY avg_fare DESC, pickup_zone LIMIT ?"
    ),
    "top_zones_revenue": (
        f"SELECT {_ZONE_COLUMNS} FROM zone_monthly_kpis "
        "ORDER BY total_revenue DESC, pickup_zone LIMIT ?"
    ),
    "top_zones_tip": (
        "SELECT pickup_zone, borough, trips, avg_fare, avg_tip_pct, total_revenue, row_id "
        "FROM zone_monthly_kpis ORDER BY avg_tip_pct DESC, pickup_zone LIMIT ?"
    ),
    "daily_kpi": (
        "SELECT pickup_date, trips, avg_fare, avg_distance, avg_tip, total_revenue, row_id "
        "FROM daily_kpis WHERE CAST(pickup_date AS DATE) = CAST(? AS DATE)"
    ),
    "busiest_hour": (
        "SELECT pickup_hour, trips, avg_fare, row_id FROM hourly_demand "
        "ORDER BY trips DESC, pickup_hour LIMIT ?"
    ),
    "quietest_hour": (
        "SELECT pickup_hour, trips, avg_fare, row_id FROM hourly_demand "
        "ORDER BY trips ASC, pickup_hour LIMIT ?"
    ),
    "borough_compare": (
        "SELECT borough, trips, avg_fare, total_revenue, row_id FROM borough_kpis "
        "WHERE CAST(? AS VARCHAR) IS NULL OR lower(borough) = lower(CAST(? AS VARCHAR)) "
        "ORDER BY trips DESC, borough"
    ),
    "zone_lookup": (
        f"SELECT {_ZONE_COLUMNS} FROM zone_monthly_kpis "
        "WHERE contains(lower(coalesce(pickup_zone, '')), lower(?)) "
        "ORDER BY trips DESC, pickup_zone LIMIT ?"
    ),
    "month_total": (
        "SELECT month, SUM(trips) AS trips, "
        "SUM(total_revenue) AS total_revenue, "
        "SUM(avg_fare * trips) / NULLIF(SUM(trips), 0) AS avg_fare "
        "FROM zone_monthly_kpis WHERE month = ? GROUP BY month"
    ),
}
_QUERY_TABLES = {
    "top_zones_trips": ("zone_monthly_kpis",),
    "top_zones_fare": ("zone_monthly_kpis",),
    "top_zones_revenue": ("zone_monthly_kpis",),
    "top_zones_tip": ("zone_monthly_kpis",),
    "daily_kpi": ("daily_kpis",),
    "busiest_hour": ("hourly_demand",),
    "quietest_hour": ("hourly_demand",),
    "borough_compare": ("borough_kpis",),
    "zone_lookup": ("zone_monthly_kpis",),
    "month_total": ("zone_monthly_kpis",),
}


def conn(table_names: Iterable[str] = None, strict: bool = False):
    """Return an in-memory DuckDB connection with requested Gold Delta views registered."""
    connection = duckdb.connect(database=":memory:")
    try:
        for name in table_names if table_names is not None else GOLD_TABLES:
            if name not in GOLD_TABLES:
                raise ValueError(f"Unknown Gold table: {name}")
            path = GOLD_TABLES[name]
            try:
                arrow_table = DeltaTable(path).to_pyarrow_table()
                connection.register(name, arrow_table)
            except Exception as exc:
                if strict:
                    raise RuntimeError(
                        f"Could not register Gold Delta table '{name}' at '{path}'"
                    ) from exc
                log.warning("Gold Delta table '%s' is unavailable at '%s': %s", name, path, exc)
        return connection
    except Exception:
        connection.close()
        raise


def _parameters_for(key: str, params: Dict) -> Tuple:
    if key not in _TEMPLATES:
        raise ValueError(f"Unknown SQL template: {key}")
    params = params or {}
    if key in {"top_zones_trips", "top_zones_fare", "top_zones_revenue", "top_zones_tip", "busiest_hour", "quietest_hour"}:
        raw_limit = params.get("n", 5)
        if isinstance(raw_limit, bool) or not isinstance(raw_limit, int) or not 1 <= raw_limit <= 100:
            raise ValueError("Template parameter 'n' must be an integer between 1 and 100")
        return (raw_limit,)
    if key == "zone_lookup":
        zone = str(params.get("zone", "")).strip()
        if not zone or len(zone) > 100:
            raise ValueError("Template parameter 'zone' must contain 1 to 100 characters")
        raw_limit = params.get("n", 10)
        if isinstance(raw_limit, bool) or not isinstance(raw_limit, int) or not 1 <= raw_limit <= 100:
            raise ValueError("Template parameter 'n' must be an integer between 1 and 100")
        return (zone, raw_limit)
    if key == "daily_kpi":
        raw_date = str(params.get("date", ""))
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", raw_date):
            raise ValueError("Template parameter 'date' must use YYYY-MM-DD format")
        try:
            date.fromisoformat(raw_date)
        except ValueError as exc:
            raise ValueError("Template parameter 'date' is not a valid calendar date") from exc
        return (raw_date,)
    if key == "month_total":
        month = str(params.get("month", "2024-01"))
        if not re.fullmatch(r"\d{4}-\d{2}", month):
            raise ValueError("Template parameter 'month' must use YYYY-MM format")
        return (month,)
    if key == "borough_compare":
        borough = params.get("borough")
        if borough is None:
            return (None, None)
        allowed = {
            "manhattan",
            "brooklyn",
            "queens",
            "bronx",
            "staten island",
            "ewr",
            "unknown",
            "n/a",
        }
        normalized = str(borough).strip().lower()
        if normalized not in allowed:
            raise ValueError("Template parameter 'borough' must be a known NYC borough")
        return (normalized, normalized)
    return ()


def run_template(key: str, params: Dict):
    query = _TEMPLATES[key] if key in _TEMPLATES else None
    if query is None:
        raise ValueError(f"Unknown SQL template: {key}")
    bound_parameters = _parameters_for(key, params)
    connection = conn(_QUERY_TABLES[key], strict=True)
    try:
        frame = connection.execute(query, bound_parameters).fetchdf()
        return frame, query
    except Exception:
        log.exception("SQL template execution failed: %s", key)
        raise
    finally:
        connection.close()


def list_templates():
    return list(_TEMPLATES)


def table_row_count(name: str) -> int:
    if name not in GOLD_TABLES:
        raise ValueError(f"Unknown Gold table: {name}")
    connection = conn((name,))
    try:
        return int(connection.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0])
    finally:
        connection.close()


def all_table_counts():
    counts = {}
    for name in GOLD_TABLES:
        try:
            counts[name] = table_row_count(name)
        except Exception as exc:
            log.warning("Cannot count Gold Delta table '%s': %s", name, exc)
            counts[name] = 0
    return counts


def get_dashboard_data():
    connection = conn(strict=False)
    queries = {
        "daily": (
            "SELECT CAST(pickup_date AS VARCHAR) AS pickup_date, trips, avg_fare, "
            "avg_distance, total_revenue FROM daily_kpis ORDER BY pickup_date"
        ),
        "zone_daily": (
            "SELECT CAST(pickup_date AS VARCHAR) AS pickup_date, pickup_zone, borough, "
            "trips, avg_fare, total_revenue FROM zone_daily_kpis "
            "ORDER BY pickup_date, trips DESC"
        ),
        "zones": (
            "SELECT month, pickup_zone, borough, trips, avg_fare, total_revenue "
            "FROM zone_monthly_kpis ORDER BY trips DESC LIMIT 500"
        ),
        "hourly": (
            "SELECT pickup_hour, trips, avg_fare FROM hourly_demand ORDER BY pickup_hour"
        ),
        "boroughs": (
            "SELECT borough, trips, avg_fare, total_revenue FROM borough_kpis "
            "ORDER BY trips DESC"
        ),
    }
    result = {}
    try:
        for name, query in queries.items():
            try:
                result[name] = connection.execute(query).fetch_arrow_table().to_pylist()
            except Exception as exc:
                log.warning("Dashboard data unavailable for %s: %s", name, exc)
                result[name] = []
    finally:
        connection.close()

    daily_rows = result["daily"]
    trips = sum(int(row.get("trips") or 0) for row in daily_rows)
    revenue = sum(float(row.get("total_revenue") or 0) for row in daily_rows)
    weighted_fare = sum(
        float(row.get("avg_fare") or 0) * int(row.get("trips") or 0)
        for row in daily_rows
    )
    return {
        "kpis": {
            "trips": trips,
            "avg_fare": weighted_fare / trips if trips else 0.0,
            "revenue": revenue,
            "active_days": len(daily_rows),
        },
        **result,
        "tables": all_table_counts(),
    }
