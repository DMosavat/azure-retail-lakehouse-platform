# Azure Data Factory Pipeline Design

## Pipeline Name

pl_retail_data_platform_main

## Purpose

This pipeline orchestrates the end-to-end retail data platform workflow from raw ingestion to gold analytics tables.

## Pipeline Flow

```text
1. Validate raw data availability
2. Run bronze ingestion notebook
3. Run silver transformation notebook
4. Run gold aggregation notebook
5. Run gold star schema notebook
```

## Activities

1. Bronze Ingestion

Databricks Notebook Activity:

```text
notebooks/01_bronze_ingestion.py
```

2. Silver Transformation

Databricks Notebook Activity:

```text
notebooks/02_silver_transformation.py
```

3. Gold Aggregations

Databricks Notebook Activity:

```text
notebooks/03_gold_aggregations.py
```

4. Gold Star Schema

Databricks Notebook Activity:

```text
notebooks/04_gold_star_schema.py
```

## Dependencies

```text
Bronze → Silver → Gold Aggregations → Gold Star Schema
```

## Failure Handling

- Retry failed Databricks activities
- Stop downstream activities on failure
- Log pipeline run status
- Send alert on failure

## Parameters

```text
Parameter	        Description
environment	        dev / test / prod
processing_date	    Date used for incremental processing
raw_base_path	    Raw data path
bronze_base_path	Bronze data path
silver_base_path	Silver data path
gold_base_path	    Gold data path
```

## Cloud ADF Pipeline

Pipeline name:

```text
pl_retail_data_platform_cloud
```

### Parameter:

```text

processing_date
```

### Flow:

```text

run_bronze_cloud
    ↓
run_silver_cloud
    ↓
run_gold_cloud
```

### Each Databricks activity passes:

```text

processing_date = @pipeline().parameters.processing_date
```

## Schedule Trigger

Trigger name:

```text
trg_retail_daily
```

### Schedule:

```text
Daily at 06:00 (Europe/Stockholm)
```

### Parameter:

```text
processing_date = @formatDateTime(addDays(utcNow(),-1),'yyyy-MM-dd')
```

## Monitoring with Log Analytics

### Log Analytics workspace:

```text
law-retail-data-platform-dev
```

### ADF diagnostic setting:

```text
ds-adf-retail-logs
```

### Enabled log categories:

```text
PipelineRuns
ActivityRuns
TriggerRuns
```

### Sample KQL:

```text
ADFPipelineRun
| where TimeGenerated > ago(24h)
| project TimeGenerated, PipelineName, Status, RunId, Start, End
| order by TimeGenerated desc
```

## Alerting

Alert name:

```text
adf-pipeline-failure-alert
```

### Trigger condition:

```text

ADFPipelineRun
| where Status == "Failed"
| where TimeGenerated > ago(5m)
```

### Action:

```text

Email notification
```
