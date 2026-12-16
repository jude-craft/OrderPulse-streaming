"""Central configuration. Values come from environment variables; see .env.example."""
import os
from pathlib import Path

from dotenv import load_dotenv

# src/streamstore/config.py
PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")        

DATA_DIR = Path(os.getenv("STREAMSTORE_DATA_DIR", PROJECT_ROOT / "data"))
CHECKPOINT_DIR = DATA_DIR / "checkpoints"

# Non-secret settings: safe defaults 
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
ORDERS_TOPIC = os.getenv("ORDERS_TOPIC", "orders")

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:8333")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "streamstore")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "streamstore-secret")
LAKE_BUCKET = os.getenv("LAKE_BUCKET", "streamstore-lake")
LAKE_BASE_URI = os.getenv("LAKE_BASE_URI", f"s3a://{LAKE_BUCKET}")
LAKE_ORDERS_PATH = f"{LAKE_BASE_URI}/orders"

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "streamstore")
POSTGRES_USER = os.getenv("POSTGRES_USER", "streamstore")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "streamstore")


def require(name: str) -> str:
    """Read a secret from the environment. No default: fail loudly if it's missing."""
    value = os.getenv(name)
    if not value:
        raise RuntimeError(
            f"Missing required setting {name}. Copy .env.example to .env and fill it in."
        )
    return value