from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

DATA_DIR = BASE_DIR / "data"

RAW_DIR = DATA_DIR / "raw"
SAMPLE_DIR = DATA_DIR / "sample"

BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"

RANDOM_SEED = 42

NUM_CUSTOMERS = 1000
NUM_PRODUCTS = 200
NUM_ORDERS = 5000

TABLES = [
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
]

INCREMENTAL_TABLES = [
    "orders",
    "order_items",
    "payments",
]

DIMENSION_TABLES = [
    "customers",
    "products",
]