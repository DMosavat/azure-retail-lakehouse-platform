import random
from datetime import datetime, timedelta

import pandas as pd
from faker import Faker

from config import (
    RAW_DIR,
    SAMPLE_DIR,
    BRONZE_DIR,
    SILVER_DIR,
    GOLD_DIR,
    RANDOM_SEED,
    NUM_CUSTOMERS,
    NUM_PRODUCTS,
    NUM_ORDERS,
)

fake = Faker()
Faker.seed(RANDOM_SEED)
random.seed(RANDOM_SEED)


def ensure_directories() -> None:
    """Create required data directories if they do not exist."""
    for directory in [RAW_DIR, SAMPLE_DIR, BRONZE_DIR, SILVER_DIR, GOLD_DIR]:
        directory.mkdir(parents=True, exist_ok=True)


def generate_customers() -> pd.DataFrame:
    """Generate synthetic customer data."""
    customers = []

    for customer_id in range(1, NUM_CUSTOMERS + 1):
        customers.append({
            "customer_id": customer_id,
            "first_name": fake.first_name(),
            "last_name": fake.last_name(),
            "email": fake.email(),
            "country": random.choice(["Sweden", "Norway", "Denmark", "Finland", "Germany"]),
            "city": fake.city(),
            "created_at": fake.date_time_between(start_date="-2y", end_date="now"),
        })

    return pd.DataFrame(customers)


def generate_products() -> pd.DataFrame:
    """Generate synthetic product data."""
    categories = ["Electronics", "Clothing", "Home", "Books", "Sports", "Beauty"]
    products = []

    for product_id in range(1, NUM_PRODUCTS + 1):
        products.append({
            "product_id": product_id,
            "product_name": fake.word().title(),
            "category": random.choice(categories),
            "unit_price": round(random.uniform(5, 500), 2),
            "created_at": fake.date_time_between(start_date="-2y", end_date="now"),
        })

    return pd.DataFrame(products)


def generate_orders(customers: pd.DataFrame) -> pd.DataFrame:
    """Generate synthetic order data."""
    orders = []

    for order_id in range(1, NUM_ORDERS + 1):
        customer_id = random.choice(customers["customer_id"].tolist())
        order_date = fake.date_time_between(start_date="-1y", end_date="now")

        orders.append({
            "order_id": order_id,
            "customer_id": customer_id,
            "order_date": order_date,
            "order_status": random.choice(["completed", "cancelled", "pending", "returned"]),
        })

    return pd.DataFrame(orders)


def generate_order_items(orders: pd.DataFrame, products: pd.DataFrame) -> pd.DataFrame:
    """Generate synthetic order item data."""
    order_items = []
    order_item_id = 1
    product_ids = products["product_id"].tolist()

    for order_id in orders["order_id"]:
        number_of_items = random.randint(1, 5)

        for _ in range(number_of_items):
            product_id = random.choice(product_ids)
            quantity = random.randint(1, 4)

            unit_price = products.loc[
                products["product_id"] == product_id,
                "unit_price"
            ].iloc[0]

            order_items.append({
                "order_item_id": order_item_id,
                "order_id": order_id,
                "product_id": product_id,
                "quantity": quantity,
                "unit_price": unit_price,
                "line_total": round(quantity * unit_price, 2),
            })

            order_item_id += 1

    return pd.DataFrame(order_items)


def generate_payments(orders: pd.DataFrame, order_items: pd.DataFrame) -> pd.DataFrame:
    """Generate synthetic payment data."""
    payments = []

    order_totals = (
        order_items
        .groupby("order_id")["line_total"]
        .sum()
        .reset_index()
        .rename(columns={"line_total": "amount"})
    )

    for _, row in order_totals.iterrows():
        order = orders.loc[orders["order_id"] == row["order_id"]].iloc[0]

        payments.append({
            "payment_id": len(payments) + 1,
            "order_id": int(row["order_id"]),
            "payment_method": random.choice(["card", "swish", "klarna", "paypal"]),
            "payment_status": "paid" if order["order_status"] == "completed" else random.choice(["failed", "pending", "refunded"]),
            "amount": round(row["amount"], 2),
            "payment_date": order["order_date"] + timedelta(minutes=random.randint(1, 60)),
        })

    return pd.DataFrame(payments)


def save_dataframes(dataframes: dict[str, pd.DataFrame]) -> None:
    """Save generated dataframes as CSV files."""
    for name, dataframe in dataframes.items():
        dataframe.to_csv(RAW_DIR / f"{name}.csv", index=False)
        dataframe.head(100).to_csv(SAMPLE_DIR / f"{name}_sample.csv", index=False)


def main() -> None:
    """Generate all synthetic retail datasets."""
    ensure_directories()

    customers = generate_customers()
    products = generate_products()
    orders = generate_orders(customers)
    order_items = generate_order_items(orders, products)
    payments = generate_payments(orders, order_items)

    save_dataframes({
        "customers": customers,
        "products": products,
        "orders": orders,
        "order_items": order_items,
        "payments": payments,
    })

    print("Data generation completed successfully.")


if __name__ == "__main__":
    main()