# Azure Setup

## Resource Group

rg-retail-data-platform-dev

## Storage Account

stretaildataplatformdev

## Container

retail

## Data Lake Structure

```text
retail/
├── raw/
├── bronze/
├── silver/
└── gold/
```

## Notes

- Hierarchical namespace must be enabled.
- The storage account is used as Azure Data Lake Storage Gen2.
- Local .env values are not committed to Git.
