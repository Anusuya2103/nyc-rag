import os
os.environ.setdefault("QDRANT_HOST", "localhost")
os.environ.setdefault("OLLAMA_HOST", "http://localhost:11434")

import pytest
from fastapi.testclient import TestClient

import app.rag as rag
from app.main import app
from app.sql_tools import run_template


client = TestClient(app)


def test_health_reports_services_and_tables():
    response = client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["api"] == "ok"
    assert "qdrant" in body
    assert "ollama" in body
    assert isinstance(body["tables"], dict)


def test_dashboard_serves_static_assets_and_data():
    page = client.get("/")
    styles = client.get("/assets/styles.css")
    script = client.get("/assets/dashboard.js")
    data = client.get("/dashboard-data")

    assert page.status_code == styles.status_code == script.status_code == data.status_code == 200
    assert "Trip operations" in page.text
    assert "canvas" in script.text
    assert isinstance(data.json()["daily"], list)
    assert set(data.json()["kpis"]) == {"trips", "avg_fare", "revenue", "active_days"}


def test_ask_returns_contract_and_sources(monkeypatch):
    monkeypatch.setattr(rag, "vector_search", lambda question: [])
    monkeypatch.setattr(rag, "ask_llm", lambda *args: ("Three zones found.", None))

    response = client.post("/ask", json={"q": "top 3 pickup zones by trips"})
    assert response.status_code == 200
    body = response.json()
    assert set(body) == {"answer", "sources", "confidence"}
    assert isinstance(body["answer"], str)
    assert isinstance(body["sources"], list)
    assert 0.0 <= body["confidence"] <= 1.0
    assert "table: gold.zone_monthly_kpis" in body["sources"]


def test_top_three_sources_match_duckdb_rows(monkeypatch):
    expected, _ = run_template("top_zones_trips", {"n": 3})
    monkeypatch.setattr(rag, "vector_search", lambda question: [])
    monkeypatch.setattr(rag, "ask_llm", lambda *args: (None, "offline"))

    response = client.post(
        "/ask",
        json={"q": "What were the top 3 pickup zones by number of trips in January 2024?"},
    )
    assert response.status_code == 200
    body = response.json()
    assert "Ollama unavailable" in body["answer"]
    assert "SQL result" in body["answer"]
    for row_id in expected["row_id"].astype(str):
        assert f"row_id: {row_id}" in body["sources"]


def test_out_of_scope_returns_low_confidence_without_sources(monkeypatch):
    monkeypatch.setattr(rag, "vector_search", lambda question: [])
    monkeypatch.setattr(rag, "ask_llm", lambda *args: pytest.fail("LLM should not be called"))

    response = client.post("/ask", json={"q": "weather in Paris"})
    assert response.status_code == 200
    body = response.json()
    assert body["answer"] == "I don't have data to answer that."
    assert body["confidence"] <= 0.2
    assert body["sources"] == []


@pytest.mark.parametrize(
    ("question", "expected"),
    [
        ("top 3 pickup zones by trips", ("top_zones_trips", {"n": 3})),
        ("average fare on 2024-01-15", ("daily_kpi", {"date": "2024-01-15"})),
        ("compare trips in Manhattan", ("borough_compare", {"borough": "Manhattan"})),
        ("total revenue for January 2024", ("month_total", {"month": "2024-01"})),
    ],
)
def test_route_parses_supported_intents(question, expected):
    assert rag.route(question) == expected


def test_zone_route_fuzzy_matches_gold_names():
    intent, params = rag.route("trips in Midtwon Center")
    assert intent == "zone_lookup"
    assert params["zone"] == "Midtown Center"


@pytest.mark.parametrize("question", ["", "   ", "x" * 1001])
def test_ask_rejects_empty_or_oversized_question(question):
    response = client.post("/ask", json={"q": question})
    assert response.status_code == 422
