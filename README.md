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

   Unity Catalog Structure
   PurposePath: / Table Name
   Catalog: incremental_data_load
   Shared Inbound Zone: /Volumes/incremental_data_load/landing/inbound/
   Table Landing Folders: /Volumes/incremental_data_load/landing/<table_name>/
   Watermark State Files: /Volumes/incremental_data_load/landing/state/<table_name>_watermarks.json
   Archive Folders: /Volumes/incremental_data_load/landing/archive/<table_name>/<YYYY-MM-DD>/
   Target Silver Tables: incremental_data_load.silver.orders, incremental_data_load.silver.customers
   Supported Tables (TABLE_CONFIGS)Configured in file_triggering_process.ipynb:
   To onboard a new table, add one entry to TABLE_CONFIGS—no changes are required in Incremental_data_load.ipynb or the Databricks Job configuration.
   Databricks Job Configuration
   Trigger: File Arrival trigger watching /Volumes/incremental_data_load/landing/inbound/
   Task 1: (file_triggering_process)
     Type: Notebook (file_triggering_process.ipynb)
     Output: Sets dbutils.jobs.taskValues.set(key="tables_to_load", value=...) (returns [] if no recognized CSVs are found)
   Task 2 (For each): 
     Depends on: file_triggering_process
     Inputs: {{tasks.file_triggering_process.values.tables_to_load}}
     Nested Task: Notebook (Incremental_data_load.ipynb)
     Parameters:
        table_name = {{input.table_name}}
        primary_key_col = {{input.primary_key_col}}
        watermark_col = {{input.watermark_col}}
        date_col = {{input.date_col}}
(Note: Databricks .dbjob.json workflow definitions are not supported in Git folders and should remain outside the repo or listed in .gitignore.)

Key Features
   Multi-table batch routing: Handles multiple tables (e.g., orders_*.csv and customers_*.csv) arriving simultaneously in inbound/ via a For each loop.
   First-run safe: If <table_name>_watermarks.json does not exist, defaults to 1900-01-01 00:00:00 and creates both the Silver Delta table and the JSON watermark automatically.
   In-batch deduplication: Uses Window.partitionBy(primary_key_col).orderBy(F.col(watermark_col).desc()) with ROW_NUMBER() = 1 before merging.
   Timestamp-guarded MERGE INTO: Updates existing records only when source.<watermark_col> > target.<watermark_col>.
   Date-partitioned archiving: Moves processed CSVs into archive/<table_name>/<YYYY-MM-DD>/ based on the batch's max watermark date.
   
Known Limitations & Planned Improvements
   Late-arriving new keys: Pre-MERGE filtering (watermark > last_ts) can drop brand-new keys that carry an older updated_at. 
      Planned fix: let MERGE INTO handle staleness directly and advance the JSON watermark monotonically.
   Schema drift: Currently uses inferSchema=true on CSV reads. Planned fix: enforce explicit StructType schemas per table in TABLE_SCHEMAS.
