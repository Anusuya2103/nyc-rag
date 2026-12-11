import logging
from pathlib import Path

import requests
from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from qdrant_client import QdrantClient

from app.rag import ask
from app.schemas import AskRequest, AskResponse
from app.sql_tools import all_table_counts, get_dashboard_data
import pipeline.config as C


log = logging.getLogger("api")
app = FastAPI(title="NYC Taxi Data-to-Insight API", version="1.0.0")
DASHBOARD_DIR = Path(__file__).resolve().parent.parent / "dashboard"
app.mount("/assets", StaticFiles(directory=DASHBOARD_DIR), name="dashboard-assets")


@app.get("/", include_in_schema=False)
def dashboard():
    return FileResponse(DASHBOARD_DIR / "index.html")


@app.get("/dashboard-data")
def dashboard_data():
    return get_dashboard_data()

@app.get("/health")
def health():
    status = {"api": "ok", "qdrant": "unavailable", "ollama": "unavailable"}
    client = None
    try:
        client = QdrantClient(host=C.QDRANT_HOST, port=C.QDRANT_PORT, timeout=3)
        client.get_collections()
        status["qdrant"] = "ok"
    except Exception as exc:
        log.warning("Qdrant health check failed: %s", exc)
        status["qdrant"] = f"error: {exc}"
    finally:
        if client is not None:
            client.close()

    try:
        response = requests.get(f"{C.OLLAMA_HOST}/api/tags", timeout=3)
        response.raise_for_status()
        status["ollama"] = "ok"
    except requests.RequestException as exc:
        log.warning("Ollama health check failed: %s", exc)
        status["ollama"] = f"error: {exc}"

    try:
        counts = all_table_counts()
        status["tables"] = counts
        status["data"] = "ok" if any(counts.values()) else "unavailable"
    except Exception as exc:
        log.exception("Gold data health check failed")
        status["tables"] = {}
        status["data"] = f"error: {exc}"
    return status


@app.post("/ask", response_model=AskResponse)
def ask_ep(req: AskRequest):
    return ask(req.q)
