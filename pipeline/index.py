import logging
import math
import uuid
from functools import lru_cache
from typing import Dict, Iterable, List, Tuple

import numpy as np
from deltalake import DeltaTable
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, PointStruct, VectorParams
from sentence_transformers import SentenceTransformer

import pipeline.config as C


log = logging.getLogger("index")
COLLECTION_NAME = "taxi_insights"
VECTOR_SIZE = 384
QUERY_PREFIX = "Represent this sentence for searching relevant passages: "
TABLES = (
    ("gold.zone_monthly_kpis", C.GOLD_ZONE_MONTHLY),
    ("gold.daily_kpis", C.GOLD_DAILY),
    ("gold.borough_kpis", C.GOLD_BOROUGH),
    ("gold.hourly_demand", C.GOLD_HOURLY),
)
KEY_FIELDS = {
    "gold.zone_monthly_kpis": ("month", "pickup_zone", "borough", "trips"),
    "gold.daily_kpis": ("pickup_date", "trips"),
    "gold.borough_kpis": ("borough", "trips"),
    "gold.hourly_demand": ("pickup_hour", "trips"),
}


def _number(value) -> float:
    number = float(value or 0)
    return number if math.isfinite(number) else 0.0


def make_summary(table: str, row: Dict) -> str:
    if table == "gold.zone_monthly_kpis":
        return (
            f"In {row['month']}, {row['pickup_zone']} ({row['borough']}) had "
            f"{int(row['trips'])} trips, average fare ${_number(row['avg_fare']):.2f}, "
            f"average tip percentage {_number(row['avg_tip_pct']):.4f}, and "
            f"total revenue ${_number(row['total_revenue']):.2f}."
        )
    if table == "gold.daily_kpis":
        return (
            f"On {row['pickup_date']}, there were {int(row['trips'])} taxi trips, "
            f"average fare ${_number(row['avg_fare']):.2f}, "
            f"average trip distance {_number(row['avg_distance']):.2f} miles, "
            f"average tip ${_number(row['avg_tip']):.2f}, and "
            f"total revenue ${_number(row['total_revenue']):.2f}."
        )
    if table == "gold.borough_kpis":
        return (
            f"{row['borough']} had {int(row['trips'])} taxi trips, "
            f"average fare ${_number(row['avg_fare']):.2f}, and "
            f"total revenue ${_number(row['total_revenue']):.2f}."
        )
    if table == "gold.hourly_demand":
        return (
            f"At pickup hour {int(row['pickup_hour'])}:00, there were "
            f"{int(row['trips'])} taxi trips with an average fare "
            f"of ${_number(row['avg_fare']):.2f}."
        )
    raise ValueError(f"Unsupported index table: {table}")


def point_id(table: str, row_id: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"nyc-taxi:{table}:{row_id}"))


def _ensure_collection(client: QdrantClient) -> None:
    if not client.collection_exists(COLLECTION_NAME):
        client.create_collection(
            collection_name=COLLECTION_NAME,
            vectors_config=VectorParams(size=VECTOR_SIZE, distance=Distance.COSINE),
        )
        log.info("created Qdrant collection %s", COLLECTION_NAME)
        return

    info = client.get_collection(COLLECTION_NAME)
    vectors = info.config.params.vectors
    if not isinstance(vectors, VectorParams):
        raise RuntimeError(f"Collection {COLLECTION_NAME} must use a single unnamed vector")
    if vectors.size != VECTOR_SIZE or vectors.distance != Distance.COSINE:
        raise RuntimeError(
            f"Collection {COLLECTION_NAME} has incompatible vector settings; "
            f"expected size={VECTOR_SIZE}, distance=cosine"
        )


def _load_rows(table: str, path: str) -> List[Dict]:
    frame = DeltaTable(path).to_pandas()
    if "row_id" not in frame.columns:
        raise ValueError(f"Gold table {table} has no stable row_id column")
    if frame["row_id"].isna().any():
        raise ValueError(f"Gold table {table} contains null row_id values")
    return frame.to_dict(orient="records")


def _payload(table: str, row: Dict, summary: str) -> Dict:
    payload = {
        "table": table,
        "row_id": str(row["row_id"]),
        "summary": summary,
    }
    for field in KEY_FIELDS[table]:
        value = row.get(field)
        if hasattr(value, "isoformat"):
            value = value.isoformat()
        elif isinstance(value, np.generic):
            value = value.item()
        payload[field] = value
    return payload


@lru_cache(maxsize=1)
def get_model() -> SentenceTransformer:
    return SentenceTransformer(C.EMBED_MODEL)


def upsert_rows(
    table: str,
    rows: Iterable[Dict],
    model: SentenceTransformer = None,
    client: QdrantClient = None,
) -> int:
    if table not in KEY_FIELDS:
        raise ValueError(f"Unsupported index table: {table}")
    row_list = list(rows)
    if not row_list:
        return 0
    model = model or get_model()
    owns_client = client is None
    client = client or QdrantClient(host=C.QDRANT_HOST, port=C.QDRANT_PORT)
    try:
        _ensure_collection(client)
        batch_size = 64
        indexed_count = 0
        for offset in range(0, len(row_list), batch_size):
            batch = row_list[offset : offset + batch_size]
            summaries = [make_summary(table, row) for row in batch]
            vectors = model.encode(
                summaries,
                normalize_embeddings=True,
                batch_size=batch_size,
                show_progress_bar=False,
            )
            points = [
                PointStruct(
                    id=point_id(table, str(row["row_id"])),
                    vector=vector.tolist(),
                    payload=_payload(table, row, summary),
                )
                for row, summary, vector in zip(batch, summaries, vectors)
            ]
            client.upsert(collection_name=COLLECTION_NAME, points=points, wait=True)
            indexed_count += len(points)
        return indexed_count
    finally:
        if owns_client:
            client.close()


def index_gold_tables() -> int:
    model = get_model()
    client = QdrantClient(host=C.QDRANT_HOST, port=C.QDRANT_PORT)
    try:
        _ensure_collection(client)
        indexed_count = 0
        for table, path in TABLES:
            rows = _load_rows(table, path)
            indexed_count += upsert_rows(table, rows, model=model, client=client)
            log.info("upserted %d rows from %s", len(rows), table)
        log.info("indexed %d total points into %s", indexed_count, COLLECTION_NAME)
        return indexed_count
    finally:
        client.close()


if __name__ == "__main__":
    print(f"Indexed {index_gold_tables()} Gold rows into {COLLECTION_NAME}.")
