-- Spark Declarative Pipelines I

-- Constraints (data quality rules)
CREATE OR REFRESH STREAMING TABLE
(
  CONSTRAINT valid_notification EXPECT (notification IN ('Y', 'N')), -- default WARN
  CONSTRAINT valid_id EXPECT (customer_id IS NOT NULL)
    ON VIOLATION DROP ROW
  CONSTRAINT valid_date EXPECT (order_timestamp > '2021-01-01')
    ON VIOLATION FAIL UPDATE
)
AS SELECT * 
FROM STREAM table / read_files(...);


-- Gold: Salary by Department
CREATE OR REFRESH MATERIALIZED VIEW sdp_lab_3_gold.salary_by_department_gold_lab08
AS
SELECT
  Department,
  sum(Salary) AS TotalSalary
FROM sdp_lab_2_silver.employees_silver_lab08 -- no STREAM needed here, since it's a streaming table
GROUP BY Department;



-- Production example with comments and metadata
CREATE OR REFRESH STREAMING TABLE sdp_1_bronze.orders_bronze_demo10
  COMMENT "Ingest order JSON files from cloud storage"       -- Adds a comment to the table
  TBLPROPERTIES (
      "quality" = "bronze",                -- Adds a simple table property to the table
      "pipelines.reset.allowed" = false    -- prevent full table refreshes on the bronze table
  )             
AS 
SELECT 
  *,
  current_timestamp() AS processing_time,
  _metadata.file_name AS source_file
FROM STREAM read_files(
    "${source}/orders",  -- Uses the source configuration variable set in the pipeline settings
    format => 'JSON'
);


--------------------------------------------------------
-- Joining Two Streaming Tables with a Materialized View

-- This approach takes ALL ROWS from each streaming table and executes a 
-- full inner join operation, incorporating optimizations where applicable.
--------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW sdp_3_gold.full_order_info_gold_demo10
  COMMENT "Joining the orders and order status silver tables to view all orders with each individual status per order"
  TBLPROPERTIES ("quality" = "gold")
AS
SELECT
  orders.order_id,
  orders.order_timestamp,
  status.order_status,
  status.order_status_timestamp
-- Notice that the STREAM keyword was not used when referencing the streaming tables to create the MV
FROM sdp_2_silver.status_silver_demo10 status
INNER JOIN sdp_2_silver.orders_silver_demo10 orders
  ON orders.order_id = status.order_id;

-- From this gold MV we can create other gold materialized views: aggregated etc.
