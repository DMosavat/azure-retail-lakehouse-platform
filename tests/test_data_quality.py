import sys
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = PROJECT_ROOT / "src"

sys.path.append(str(SRC_DIR))

from config import RAW_DIR
from quality_checks import (
    check_no_nulls,
    check_not_empty,
    check_positive_values,
    check_required_columns,
    check_unique_key,
)


def load_raw_table(table_name: str) -> pd.DataFrame:
    """Load a raw CSV table from the local raw data directory."""
    return pd.read_csv(RAW_DIR / f"{table_name}.csv")


def test_customers_quality() -> None:
    customers = load_raw_table("customers")

    check_not_empty(customers, "customers")
    check_required_columns(
        customers,
        [
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "country",
            "city",
            "created_at",
        ],
        "customers",
    )
    check_unique_key(customers, "customer_id", "customers")
    check_no_nulls(customers, ["customer_id", "email", "country"], "customers")


def test_products_quality() -> None:
    products = load_raw_table("products")

    check_not_empty(products, "products")
    check_required_columns(
        products,
        [
            "product_id",
            "product_name",
            "category",
            "unit_price",
            "created_at",
        ],
        "products",
    )
    check_unique_key(products, "product_id", "products")
    check_no_nulls(products, ["product_id", "product_name", "unit_price"], "products")
    check_positive_values(products, ["unit_price"], "products")


def test_orders_quality() -> None:
    orders = load_raw_table("orders")

    check_not_empty(orders, "orders")
    check_required_columns(
        orders,
        [
            "order_id",
            "customer_id",
            "order_date",
            "order_status",
        ],
        "orders",
    )
    check_unique_key(orders, "order_id", "orders")
    check_no_nulls(orders, ["order_id", "customer_id", "order_date"], "orders")


def test_order_items_quality() -> None:
    order_items = load_raw_table("order_items")

    check_not_empty(order_items, "order_items")
    check_required_columns(
        order_items,
        [
            "order_item_id",
            "order_id",
            "product_id",
            "quantity",
            "unit_price",
            "line_total",
        ],
        "order_items",
    )
    check_unique_key(order_items, "order_item_id", "order_items")
    check_no_nulls(
        order_items,
        ["order_item_id", "order_id", "product_id", "quantity", "unit_price"],
        "order_items",
    )
    check_positive_values(order_items, ["quantity", "unit_price", "line_total"], "order_items")


def test_payments_quality() -> None:
    payments = load_raw_table("payments")

    check_not_empty(payments, "payments")
    check_required_columns(
        payments,
        [
            "payment_id",
            "order_id",
            "payment_method",
            "payment_status",
            "amount",
            "payment_date",
        ],
        "payments",
    )
    check_unique_key(payments, "payment_id", "payments")
    check_no_nulls(
        payments,
        ["payment_id", "order_id", "payment_method", "payment_status", "amount"],
        "payments",
    )
    check_positive_values(payments, ["amount"], "payments")