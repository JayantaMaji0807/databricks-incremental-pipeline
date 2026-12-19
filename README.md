# Databricks Incremental Data Load Pipeline

A metadata-driven, parameterized incremental ingestion pipeline built on **Databricks**, **PySpark**, **Delta Lake**, and **Unity Catalog Volumes**. It automatically routes incoming CSV files from a shared landing zone, deduplicates records in-batch, merges updates into Silver managed Delta tables, tracks isolated per-table watermarks, and archives processed files.

---

## Architecture & Flow

```text
/Volumes/incremental_data_load/landing/inbound/
        │
        ▼ (File Arrival Trigger)
1. file_triggering_process.ipynb
   ├── Detects table from filename prefix (orders_*, customers_*)
   ├── Moves CSV -> /Volumes/incremental_data_load/landing/<table_name>/
   └── Sets taskValue: tables_to_load (list of dicts, deduplicated by table)
        │
        ▼ (Databricks For Each Task)
2. Incremental_data_load.ipynb  (runs once per matched table)
   ├── Reads widget params: table_name, primary_key_col, watermark_col, date_col
   ├── Loads isolated watermark from state/<table_name>_watermarks.json
   ├── Filters new records & deduplicates in-batch via ROW_NUMBER()
   ├── Creates or MERGE INTO incremental_data_load.silver.<table_name>
   ├── Saves updated watermark to state/<table_name>_watermarks.json
   └── Archives CSV -> archive/<table_name>/<YYYY-MM-DD>/
