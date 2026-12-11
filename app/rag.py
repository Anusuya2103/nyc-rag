import logging
import re
from datetime import datetime
from difflib import get_close_matches
from functools import lru_cache
from typing import Dict, Iterable, Optional, Tuple

import requests
from deltalake import DeltaTable
from qdrant_client import QdrantClient
from sentence_transformers import SentenceTransformer

import pipeline.config as C
from app.sql_tools import run_template


log = logging.getLogger("rag")
VECTOR_PREFIX = "Represent this sentence for searching relevant passages: "
SOURCE_SCORE_THRESHOLD = 0.5
BOROUGHS = ("Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island", "EWR", "Unknown")
MONTHS = {
    "january": 1,
    "february": 2,
    "march": 3,
    "april": 4,
    "may": 5,
    "june": 6,
    "july": 7,
    "august": 8,
    "september": 9,
    "october": 10,
    "november": 11,
    "december": 12,
}


@lru_cache(maxsize=1)
def get_model() -> SentenceTransformer:
    return SentenceTransformer(C.EMBED_MODEL)


@lru_cache(maxsize=1)
def get_qdrant_client() -> QdrantClient:
    return QdrantClient(host=C.QDRANT_HOST, port=C.QDRANT_PORT, timeout=5)


@lru_cache(maxsize=1)
def _known_zones() -> Tuple[str, ...]:
    try:
        dataset = DeltaTable(C.GOLD_ZONE_MONTHLY).to_pyarrow_dataset()
        table = dataset.to_table(columns=["pickup_zone"])
        return tuple(sorted({str(value) for value in table.column("pickup_zone").to_pylist() if value}))
    except Exception as exc:
        log.info("Could not load pickup-zone names for fuzzy matching: %s", exc)
        return ()


def _fuzzy_choice(value: str, choices: Iterable[str]) -> Optional[str]:
    matches = get_close_matches(value.strip(), list(choices), n=1, cutoff=0.55)
    return matches[0] if matches else None


def _borough_from_question(question: str) -> Optional[str]:
    for borough in BOROUGHS:
        if re.search(rf"\b{re.escape(borough)}\b", question, flags=re.IGNORECASE):
            return borough
    match = re.search(r"\bborough\s+(?:of\s+)?([a-z][a-z ]{1,30})", question, re.IGNORECASE)
    if match:
        return _fuzzy_choice(match.group(1).strip(), BOROUGHS)
    return None


def _month_from_question(question: str) -> str:
    numeric = re.search(r"\b(20\d{2})[-/](0?[1-9]|1[0-2])\b", question)
    if numeric:
        return f"{numeric.group(1)}-{int(numeric.group(2)):02d}"
    named = re.search(
        r"\b(" + "|".join(MONTHS) + r")\s+(20\d{2})\b",
        question,
        re.IGNORECASE,
    )
    if named:
        return f"{named.group(2)}-{MONTHS[named.group(1).lower()]:02d}"
    return "2024-01"


def _zone_from_question(question: str) -> Optional[str]:
    match = re.search(
        r"\b(?:pickup\s+)?zone\s+(?:named\s+|called\s+)?([a-z0-9][a-z0-9 '&.-]{1,55})",
        question,
        re.IGNORECASE,
    )
    if not match:
        match = re.search(
            r"\b(?:in|from)\s+([a-z][a-z '&.-]{1,45}?)(?=\s+(?:zone|borough|in|for|during|on)\b|[?.!,]|$)",
            question,
            re.IGNORECASE,
        )
    if not match:
        return None
    candidate = match.group(1).strip()
    return _fuzzy_choice(candidate, _known_zones()) or candidate


def route(question: str) -> Tuple[Optional[str], Dict]:
    normalized = question.lower()
    count_match = re.search(r"\btop\s*(\d+)\b", normalized)
    limit = min(int(count_match.group(1)), 100) if count_match else 5

    if "top" in normalized and "tip" in normalized:
        return "top_zones_tip", {"n": limit}
    if "top" in normalized and "fare" in normalized:
        return "top_zones_fare", {"n": limit}
    if "top" in normalized and "revenue" in normalized:
        return "top_zones_revenue", {"n": limit}
    if "top" in normalized and ("zone" in normalized or "pickup" in normalized):
        return "top_zones_trips", {"n": limit}
    if "busiest hour" in normalized or "peak hour" in normalized:
        return "busiest_hour", {"n": limit}
    if "quietest hour" in normalized or "slowest hour" in normalized:
        return "quietest_hour", {"n": limit}

    date_match = re.search(r"\b(\d{4}-\d{2}-\d{2})\b", normalized)
    if date_match:
        try:
            datetime.strptime(date_match.group(1), "%Y-%m-%d")
            return "daily_kpi", {"date": date_match.group(1)}
        except ValueError:
            log.info("Ignoring invalid date in question: %s", date_match.group(1))

    borough = _borough_from_question(question)
    if borough or "borough" in normalized:
        return "borough_compare", {"borough": borough}
    if "total" in normalized or "month" in normalized:
        return "month_total", {"month": _month_from_question(normalized)}
    if "zone" in normalized or "pickup" in normalized or " in " in normalized:
        zone = _zone_from_question(question)
        if zone:
            return "zone_lookup", {"zone": zone, "n": limit}
    return None, {}


def vector_search(question: str, limit: int = 5):
    embedding = get_model().encode(
        VECTOR_PREFIX + question,
        normalize_embeddings=True,
    ).tolist()
    return get_qdrant_client().search(
        collection_name="taxi_insights",
        query_vector=embedding,
        limit=limit,
    )


def ask_llm(question: str, sql_rows: str, vector_summaries: str):
    prompt = f"""You are a data analyst. Answer only from the supplied context. Never invent or estimate numbers. If the context does not answer the question, say so. Be concise.

Question:
{question}

Exact SQL result rows:
{sql_rows or "None"}

Retrieved supporting summaries:
{vector_summaries or "None"}

Answer:"""
    try:
        response = requests.post(
            f"{C.OLLAMA_HOST}/api/generate",
            json={
                "model": C.OLLAMA_MODEL,
                "prompt": prompt,
                "stream": False,
                "options": {"temperature": 0},
            },
            timeout=120,
        )
        response.raise_for_status()
        answer = response.json().get("response", "").strip()
        return (answer or None), (None if answer else "Ollama returned an empty answer")
    except (requests.RequestException, ValueError) as exc:
        log.warning("Ollama answer generation failed: %s", exc)
        return None, str(exc)


def compute_confidence(sql_frame, vector_results, answer: str, sql_rows_text: str) -> float:
    sql_hit = 1.0 if sql_frame is not None and not sql_frame.empty else 0.0
    similarities = [max(0.0, min(1.0, float(result.score))) for result in vector_results[:5]]
    mean_similarity = sum(similarities) / len(similarities) if similarities else 0.0
    answer_numbers = set(re.findall(r"-?\d+(?:\.\d+)?", answer or ""))
    sql_numbers = set(re.findall(r"-?\d+(?:\.\d+)?", sql_rows_text or ""))
    numeric_grounding = (
        len(answer_numbers & sql_numbers) / len(answer_numbers) if answer_numbers else 0.0
    )
    score = 0.5 * sql_hit + 0.3 * mean_similarity + 0.2 * numeric_grounding
    return round(max(0.0, min(1.0, score)), 3)


def _source_list(sql_frame, key: Optional[str], vector_results) -> list[str]:
    sources = []
    used_rows = set()
    if sql_frame is not None and not sql_frame.empty and key:
        table = key_to_table(key)
        sources.append(f"table: gold.{table}")
        for row_id in sql_frame.get("row_id", []).tolist():
            source = f"row_id: {row_id}"
            sources.append(source)
            used_rows.add((f"gold.{table}", str(row_id)))

    added_tables = {source for source in sources if source.startswith("table: ")}
    for result in vector_results:
        if float(result.score) < SOURCE_SCORE_THRESHOLD:
            continue
        payload = result.payload or {}
        table = str(payload.get("table", ""))
        row_id = str(payload.get("row_id", ""))
        if not table or not row_id or (table, row_id) in used_rows:
            continue
        table_source = f"table: {table}"
        if table_source not in added_tables:
            sources.append(table_source)
            added_tables.add(table_source)
        sources.append(f"row_id: {row_id}")
        used_rows.add((table, row_id))
    return sources


def ask(question: str) -> Dict:
    key, params = route(question)
    sql_frame = None
    if key:
        try:
            sql_frame, _ = run_template(key, params)
        except Exception:
            log.exception("SQL route failed: %s", key)

    try:
        vector_results = vector_search(question)
    except Exception as exc:
        log.warning("Qdrant retrieval failed: %s", exc)
        vector_results = []

    relevant_vectors = [
        result for result in vector_results if float(result.score) >= SOURCE_SCORE_THRESHOLD
    ]
    has_sql_rows = sql_frame is not None and not sql_frame.empty
    if not has_sql_rows and not relevant_vectors:
        return {"answer": "I don't have data to answer that.", "sources": [], "confidence": 0.1}

    sql_rows_text = (
        sql_frame.drop(columns=["row_id"], errors="ignore").to_string(index=False)
        if has_sql_rows
        else ""
    )
    vector_summaries = "\n".join(
        f"[{result.payload.get('table')} row_id={result.payload.get('row_id')}] "
        f"{result.payload.get('summary')}"
        for result in relevant_vectors[:5]
        if result.payload
    )
    answer, error = ask_llm(question, sql_rows_text, vector_summaries)
    if answer is None:
        if has_sql_rows:
            answer = f"Ollama unavailable ({error}). SQL result:\n{sql_rows_text}"
        else:
            answer = f"Ollama unavailable ({error}). Retrieved context:\n{vector_summaries}"

    confidence = compute_confidence(sql_frame, vector_results, answer, sql_rows_text)
    if not has_sql_rows and confidence <= 0.2:
        return {"answer": "I don't have data to answer that.", "sources": [], "confidence": confidence}
    return {
        "answer": answer,
        "sources": _source_list(sql_frame, key, relevant_vectors),
        "confidence": confidence,
    }


def key_to_table(key: str) -> str:
    return {
        "top_zones_trips": "zone_monthly_kpis",
        "top_zones_fare": "zone_monthly_kpis",
        "top_zones_revenue": "zone_monthly_kpis",
        "top_zones_tip": "zone_monthly_kpis",
        "daily_kpi": "daily_kpis",
        "busiest_hour": "hourly_demand",
        "quietest_hour": "hourly_demand",
        "borough_compare": "borough_kpis",
        "zone_lookup": "zone_monthly_kpis",
        "month_total": "zone_monthly_kpis",
    }.get(key, "unknown")
