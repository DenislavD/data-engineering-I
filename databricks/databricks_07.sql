-- Spark Declarative Pipelines II

-- Exploring the Event Log (published to a table from the ETL Pipeline settings)
CREATE OR REPLACE TEMPORARY VIEW dq_source_vw AS
SELECT explode(
            from_json(details:flow_progress:data_quality:expectations,
                      "array<struct<name: string, dataset: string, passed_records: int, failed_records: int>>")
          ) AS row_expectations
   FROM sdp_1_bronze.event_log_demo10
   WHERE event_type = 'flow_progress';


-- View the data
SELECT
  row_expectations.dataset as dataset,
  row_expectations.name as expectation,
  SUM(row_expectations.passed_records) as passing_records,
  SUM(row_expectations.failed_records) as warnings_records
FROM dq_source_vw
GROUP BY row_expectations.dataset, row_expectations.name
ORDER BY dataset;


-- Processing CDC Data with AUTO CDC INTO
CREATE OR REFRESH STREAMING TABLE sdp_2_silver.scd_type_1_customers_silver_demo12
    COMMENT 'SCD Type 1 Historical Customer Data';
-- Perform SCD update Type 1
CREATE FLOW scd_type_1_flow AS
AUTO CDC INTO sdp_2_silver.scd_type_1_customers_silver_demo12 -- target
FROM STREAM sdp_1_bronze.customers_bronze_clean_demo12  -- source containing operation type NEW/UPDATE/DELETE
    KEYS (customer_id)                                  -- columns combination for identifying records
    APPLY AS DELETE WHEN operation = 'DELETE'
    SEQUENCE BY timestamp_datetime                      -- defines order for applying changes
    COLUMNS * EXCEPT (timestamp, _rescued_data, operation)
    STORED AS SCD TYPE 1;                               -- Type 1: Overwrite (simplest)

