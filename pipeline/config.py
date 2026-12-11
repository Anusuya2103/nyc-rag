import os
import logging
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
	level=getattr(logging, os.getenv("LOG_LEVEL", "INFO").upper(), logging.INFO),
	format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger(__name__)


def _int_env(name, default, minimum=1, maximum=None):
	raw_value = os.getenv(name)
	if raw_value is None:
		return default
	try:
		value = int(raw_value)
	except ValueError:
		log.warning("Invalid integer for %s; using the default", name)
		return default
	if value < minimum or (maximum is not None and value > maximum):
		log.warning("Out-of-range value for %s; using the default", name)
		return default
	return value


DATA_DIR = os.getenv("DATA_DIR", "./data")
DELTA_DIR = os.getenv("DELTA_DIR", "./delta")
TRIP_DATA_URL = os.getenv(
	"TRIP_DATA_URL",
	"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet",
)
ZONES_DATA_URL = os.getenv(
	"ZONES_DATA_URL",
	"https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv",
)
QDRANT_HOST = os.getenv("QDRANT_HOST", "localhost")
QDRANT_PORT = _int_env("QDRANT_PORT", 6333, maximum=65535)
OLLAMA_HOST = os.getenv("OLLAMA_HOST", "http://localhost:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3.2:3b")
EMBED_MODEL = os.getenv("EMBED_MODEL", "BAAI/bge-small-en-v1.5")
GOLD_DIR = os.getenv("GOLD_DIR", "./delta/gold")
GE_REPORT = os.getenv("GE_REPORT", "./data/quality/results.json")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
STREAM_RATE = _int_env("STREAM_RATE", 50)
STREAM_TOPIC = os.getenv("STREAM_TOPIC", "trips")
API_URL = os.getenv("API_URL", "http://localhost:8000")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ROOT_USER = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_ROOT_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "taxi")
BRONZE = os.path.join(DELTA_DIR, "bronze")
SILVER = os.path.join(DELTA_DIR, "silver")
GOLD_DAILY = os.path.join(DELTA_DIR, "gold", "daily_kpis")
GOLD_ZONE_DAILY = os.path.join(DELTA_DIR, "gold", "zone_daily_kpis")
GOLD_ZONE_MONTHLY = os.path.join(DELTA_DIR, "gold", "zone_monthly_kpis")
GOLD_HOURLY = os.path.join(DELTA_DIR, "gold", "hourly_demand")
GOLD_BOROUGH = os.path.join(DELTA_DIR, "gold", "borough_kpis")
BRONZE_ZONES = os.path.join(DELTA_DIR, "bronze_zones")
