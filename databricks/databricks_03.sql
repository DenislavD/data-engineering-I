
-- Augmenting bronze table on ingestion with _metadata

-- CREATE TABLE <name> AS ..
SELECT *, cast(from_unixtime(user_first_touch_timestamp/1000000) 
  AS DATE) AS user_first_touch_date, -- converting UNIX timestamp to timestamp
  
  _metadata.file_modification_time AS file_modification_time,
  _metadata.file_name AS source_file,

  current_timestamp() as ingestion_time
FROM read_files('/Volumes/dbacademy_ecommerce/v01/raw/users-historical',
  format => 'parquet')
LIMIT 10;

-- we can then check for example how many rows came from each Parquet source file:
SELECT source_file, COUNT(*) as total
FROM historical_users_bronze
GROUP BY source_file
ORDER BY source_file;

-- Using the _rescued_data column

-- Initial data inspection from a folder
SELECT * FROM csv.`/Volumes/dbacademy_ecommerce/v01/raw/sales-csv` LIMIT 5; -- 1-col result:
_c0
order_id|email|transactions_timestamp|total_item_quantity|purchase_revenue_in_usd|unique_items|items
298592|sandovalaustin@holder.com|1592629288475307|1|850.5|1|[{'coupon': 'NEWBED10',..


values('/Volumnes/' || my_catalog) -- returns the path as string

-- Defining the schema
SELECT * 
FROM read_files('/Volumes..',
  format => 'csv',
  sep => '|',
  header => true,
  schema => '''
    order_id INT,
    email STRING,
    transactions_timestamp BIGINT
  ''',
  rescueddatacolumn => '_rescued_data' -- Create the _rescued_data column
);

-- Get item from _rescued_data JSON ( : )
CAST(_rescued_data: _c0 AS BIGINT) AS order_id
-- Rescue incorrect data ($100 instead of 100)
COALESCE(price, REPLACE(_rescued_data: price, '$', '')) AS price_fixed
