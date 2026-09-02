# Bi-Directional Metastores Synchronisation between AWS Glue and Databricks Unity Catalog

Bi-directional synchronization of external tables between the AWS Glue Data Catalog and Databricks Unity Catalog.

The script keeps external table definitions consistent across both catalogs so the same S3-backed tables can be queried from either engine without manual
re-creation. It syncs:
- table and schema metadata (columns, types, partitions) for external tables
- Glue databases mapped to Unity Catalog catalogs/schemas
- table properties and tags/classifications

Sync runs in both directions (Glue → UC and UC → Glue) and is packaged as a Databricks Asset Bundle so it can be deployed as a scheduled Databricks job.

## Installation

This project ships as a [Databricks Asset Bundle](https://docs.databricks.com/en/dev-tools/bundles/index.html).

**Prerequisites**

- [Databricks CLI](https://docs.databricks.com/en/dev-tools/cli/install.html) v0.218+ (`databricks --version`)
- A Databricks workspace on AWS with Unity Catalog enabled
- An AWS IAM role/credentials with read/write access to the Glue Data Catalog
- A configured CLI profile: `databricks configure` (or `DATABRICKS_HOST` / `DATABRICKS_TOKEN`)

**Deploy**

```bash
# 1. Clone
git clone https://github.com/databricks-solutions/sync-glue-uc.git
cd sync-glue-uc

# 2. Review/adjust bundle config (target workspace, catalog, Glue region, schedule)
#    See databricks.yml and the variables it declares.

# 3. Deploy to your target
databricks bundle deploy --target dev --profile <your-profile>

# 4. Run the sync job
databricks bundle run <job-name> --target dev --profile <your-profile>
```

## How to get help

Databricks support doesn't cover this content. For questions or bugs, please open a GitHub issue and the team will help on a best effort basis.


## License

&copy; 2026 Databricks, Inc. All rights reserved. The source in this notebook is provided subject to the Databricks License [https://databricks.com/db-license-source].  All included or referenced third party libraries are subject to the licenses set forth below.

| library                                | description             | license    | source                                              |
|----------------------------------------|-------------------------|------------|-----------------------------------------------------|
