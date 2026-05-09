# Azure Databricks Setup

## Workspace

### Name:

```text
dbw-retail-data-platform-dev
```

### Resource Group:

rg-retail-data-platform-dev

### Region:

Sweden Central / North Europe

## Development Compute

### Compute name:

dbc-retail-dev

### Recommended configuration:

Runtime: 15.4 LTS
Mode: Single node
Worker type: Standard_D4ds_v4
Photon acceleration: Enabled
Auto termination: 15 minutes
Spot workers: Enabled
Azure Key Vault-backed Secret Scope

### Scope name:

kv-retail-scope

### Key Vault name:

kv-retail-data-platform-dev

### Secrets stored in Key Vault:

azure-client-id
azure-client-secret
azure-tenant-id
Secret Scope Test

## Run this inside a Databricks notebook attached to dbc-retail-dev:

```python

client_id = dbutils.secrets.get(
scope="kv-retail-scope",
key="azure-client-id"
)

print(client_id[:5])
```

Do not print full secret values.

## ADLS Authentication Pattern

Databricks reads Service Principal credentials from Key Vault-backed Secret Scope and uses OAuth to access ADLS Gen2.

```python
storage_account = "stretaildataplatformdev"

client_id = dbutils.secrets.get("kv-retail-scope", "azure-client-id")
client_secret = dbutils.secrets.get("kv-retail-scope", "azure-client-secret")
tenant_id = dbutils.secrets.get("kv-retail-scope", "azure-tenant-id")

spark.conf.set(
    f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net",
    "OAuth",
)

spark.conf.set(
    f"fs.azure.account.oauth.provider.type.{storage_account}.dfs.core.windows.net",
    "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
)

spark.conf.set(
    f"fs.azure.account.oauth2.client.id.{storage_account}.dfs.core.windows.net",
    client_id,
)

spark.conf.set(
    f"fs.azure.account.oauth2.client.secret.{storage_account}.dfs.core.windows.net",
    client_secret,
)

spark.conf.set(
    f"fs.azure.account.oauth2.client.endpoint.{storage_account}.dfs.core.windows.net",
    f"https://login.microsoftonline.com/{tenant_id}/oauth2/token",
)
```

## Raw Data Upload

Raw CSV files are uploaded to:

```text
abfss://retail@stretaildataplatformdev.dfs.core.windows.net/raw
```

### Files:

```text
customers.csv
products.csv
orders.csv
order_items.csv
payments.csv
```

## Cloud Notebook Version

The cloud-ready bronze notebook is stored in:

```text
notebooks/01_bronze_ingestion_cloud.py
```

### It is designed to run inside Azure Databricks and uses:

- Key Vault-backed Databricks Secret Scope
- Service Principal authentication
- ADLS Gen2 paths
- Delta Lake output

## Bronze Cloud Execution

The bronze ingestion notebook reads raw CSV files from ADLS and writes partitioned Delta tables to:

```text
abfss://retail@stretaildataplatformdev.dfs.core.windows.net/bronze
```

### Bronze tables:

```text

customers
products
orders
order_items
payments
```

## Silver Cloud Execution

The silver transformation notebook reads Bronze Delta tables from ADLS and writes cleaned Silver Delta tables to:

```text
abfss://retail@stretaildataplatformdev.dfs.core.windows.net/silver
```

### Silver tables:

```text
customers
products
orders
order_items
payments
```

## Gold Cloud Execution

The gold cloud notebook creates KPI tables and star schema tables from Silver Delta data.

Gold path:

```text
abfss://retail@stretaildataplatformdev.dfs.core.windows.net/gold
```

### Gold tables:

```text

daily_revenue
revenue_by_category
revenue_by_country
payment_method_summary
dim_customers
dim_products
fact_orders
fact_order_items
fact_payments
```

## Databricks Workflow Job

Job name:

```text
job-retail-data-platform-dev
```

### Task flow:

```text

bronze_ingestion
    ↓
silver_transformation
    ↓
gold_processing
```

#### The job executes the full cloud pipeline from Raw to Gold.

## Job Notifications

The Databricks workflow job is configured with failure notifications.

Notification trigger:

```text
On failure
```

### Optional duration warning:

20 minutes

## Power BI Integration

Gold data is exposed via Azure Data Lake Storage Gen2.

### Path:

```text
Spark:    abfss://retail@stretaildataplatformdev.dfs.core.windows.net/gold
Power BI: https://stretaildataplatformdev.dfs.core.windows.net/retail/gold
```

Power BI connects using:

```text

Azure Data Lake Storage Gen2 connector
```

### Sample tables:

```text

daily_revenue
revenue_by_category
revenue_by_country
```

## Unity Catalog

### Catalog:

```text
retail
```

### Schemas:

```text

bronze
silver
gold
```

### Purpose:

```text

Centralized data governance and access control
```
