import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent.parent

ENVIRONMENT = os.getenv("ENVIRONMENT", "local")

DATA_DIR = BASE_DIR / "data"

LOCAL_RAW_DIR = DATA_DIR / "raw"
LOCAL_SAMPLE_DIR = DATA_DIR / "sample"
LOCAL_BRONZE_DIR = DATA_DIR / "bronze"
LOCAL_SILVER_DIR = DATA_DIR / "silver"
LOCAL_GOLD_DIR = DATA_DIR / "gold"

AZURE_STORAGE_ACCOUNT = os.getenv("AZURE_STORAGE_ACCOUNT", "")
AZURE_CONTAINER = os.getenv("AZURE_CONTAINER", "retail")

def get_azure_credentials():
    """Return Azure credentials for Service Principal."""
    return {
        "client_id": os.getenv("AZURE_CLIENT_ID"),
        "client_secret": os.getenv("AZURE_CLIENT_SECRET"),
        "tenant_id": os.getenv("AZURE_TENANT_ID"),
    }

if ENVIRONMENT == "azure":
    RAW_PATH = f"abfss://{AZURE_CONTAINER}@{AZURE_STORAGE_ACCOUNT}.dfs.core.windows.net/raw"
    BRONZE_PATH = f"abfss://{AZURE_CONTAINER}@{AZURE_STORAGE_ACCOUNT}.dfs.core.windows.net/bronze"
    SILVER_PATH = f"abfss://{AZURE_CONTAINER}@{AZURE_STORAGE_ACCOUNT}.dfs.core.windows.net/silver"
    GOLD_PATH = f"abfss://{AZURE_CONTAINER}@{AZURE_STORAGE_ACCOUNT}.dfs.core.windows.net/gold"
else:
    RAW_PATH = str(LOCAL_RAW_DIR)
    BRONZE_PATH = str(LOCAL_BRONZE_DIR)
    SILVER_PATH = str(LOCAL_SILVER_DIR)
    GOLD_PATH = str(LOCAL_GOLD_DIR)

RAW_DIR = LOCAL_RAW_DIR
SAMPLE_DIR = LOCAL_SAMPLE_DIR
BRONZE_DIR = LOCAL_BRONZE_DIR
SILVER_DIR = LOCAL_SILVER_DIR
GOLD_DIR = LOCAL_GOLD_DIR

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