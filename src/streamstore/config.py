"""Central configuration. Override any value with an environment variable."""
import os
from pathlib import Path

# src/streamstore/config.py -> project root is two levels above the package folder
PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = Path(os.getenv("STREAMSTORE_DATA_DIR", PROJECT_ROOT / "data"))

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
ORDERS_TOPIC = os.getenv("ORDERS_TOPIC", "orders")

LAKE_ORDERS_PATH = DATA_DIR / "lake" / "orders"
CHECKPOINT_DIR = DATA_DIR / "checkpoints"