# Retail Data Model

## Tables

### customers

Customer master data.

Primary key:

```text
customer_id
```

### products

Product catalog data.

Primary key:

```text
product_id
```

### orders

Order header data.

Primary key:

```text
order_id
```

Foreign key:

```text
customer_id → customers.customer_id
```

### order_items

Order line item data.

Primary key:

```text
order_item_id
```

Foreign keys:

```text
order_id → orders.order_id
product_id → products.product_id
```

### payments

Payment transaction data.

Primary key:

```text
payment_id
```

Foreign key:

```text
order_id → orders.order_id
```

## Business Metrics

The gold layer will support:

- Daily revenue
- Revenue by product category
- Revenue by country
- Order status analysis
- Payment method analysis
