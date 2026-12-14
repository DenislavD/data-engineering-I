DESCRIBE SCHEMA/TABLE/VOLUME EXTENDED <name>;

LIST '/Volumes/...'; -- Utility command in SQL, not a table function


-- for Incremental Batch, skips files already loaded
CREATE TABLE new_table;

COPY INTO new_table FROM '<dir_path>'
FILEFORMAT = <file_type>
FORMAT_OPTIONS ('header' = True, 'inferSchema' = True)
COPY_OPTIONS (<options> ~ 'mergeSchema' = 'true');

-- Python Auto Loader (batch or streaming)
(spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", "<checkpoint_path>")
        .load("/Volumes/catalog/schema/files")
      .writeStream
        .option("checkpointLocation", "<checkpoint_path>")
        .trigger(processingTime="5 seconds")
        .toTable("catalog.database.table")
)

-- Auto Loader with SQL (Declarative Pipelines)
CREATE OR REFRESH STREAMING TABLE catalog.schema.table
SCHEDULE EVERY 1 HOUR
AS
SELECT * FROM STREAM read_files('<dir_path>', format => '<file_type>');


SELECT * FROM parquet.`/Volumes/catalog_name/schema_name/volume_name/path/to/data`
-- alternative to FROM read_files(..)


-- Streaming tables with Spark Declarative Pipelines (SDP)
CREATE OR REFRESH STREAMING TABLE sql_csv_autoloader
SCHEDULE EVERY 1 WEEK     -- Scheduling the refresh is optional
AS
SELECT *
FROM STREAM read_files(
  '/Volumes/learn_lakeflow_connect_denislav_dimitrov/data_ingestion/csv_files_autoloader_source', -- Insert the path to you csv_files_autoloader_source volume (example shown)
  format => 'CSV',
  sep => '|',
  header => true
);


