-- Optional: load new files and run the job when they arrive in cloud storage.
-- Works with Amazon S3, Azure Blob Storage and Google Cloud Storage.
--
-- Must already exist (change the names to yours):
--   MY_DB.TPCH.FILES   external stage with an auto-refreshing directory table and a default file format
--   MY_DB.TPCH         your own TPC-H tables
--   The job, deployed with: deploy.py --job --source MY_DB.TPCH
USE ROLE RW_FR;
USE WAREHOUSE TPCH_PROD_WH;
USE SCHEMA TPCH_PROD.PYSPARK;

CREATE STREAM IF NOT EXISTS NEW_FILES ON STAGE MY_DB.TPCH.FILES;
CREATE TABLE IF NOT EXISTS TPCH_TRIGGER_LOG (TRIGGERED_AT TIMESTAMP_LTZ, FILE_CHANGES NUMBER);

CREATE OR REPLACE TASK TPCH_REVENUE_JOB_ON_FILE
  WAREHOUSE = TPCH_PROD_WH
  USER_TASK_TIMEOUT_MS = 3600000
  SUSPEND_TASK_AFTER_NUM_FAILURES = 3
  WHEN SYSTEM$STREAM_HAS_DATA('NEW_FILES')
AS
BEGIN
  -- Marks the files as seen. Without this INSERT the task would keep running.
  INSERT INTO TPCH_TRIGGER_LOG SELECT CURRENT_TIMESTAMP(), COUNT(*) FROM NEW_FILES;

  -- COPY skips files it has already loaded.
  COPY INTO MY_DB.TPCH.ORDERS FROM @MY_DB.TPCH.FILES/orders/;
  COPY INTO MY_DB.TPCH.LINEITEM FROM @MY_DB.TPCH.FILES/lineitem/;

  EXECUTE CODE BUNDLE TPCH_PROD.PYSPARK.TPCH_REVENUE_JOB
    ENTRYPOINT = 'main.py'
    ARGUMENTS = ('--source', 'MY_DB.TPCH', '--target', 'TPCH_PROD.PYSPARK', '--top-n', '5');
END;

ALTER TASK TPCH_REVENUE_JOB_ON_FILE RESUME;
