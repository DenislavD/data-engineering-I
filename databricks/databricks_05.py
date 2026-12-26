# Structured Streaming manual ETL pipeline 
# (Databricks promotes SDP instead)

# Every streaming query needs a unique, persistent checkpoint location
# Checkpoints track which data has been processed so far, so the stream can resume where it left off
# needs a separate checkpoint location for each layer (Bronze, Silver, Gold)
checkpoint_base = "/Volumes/.../checkpoints"

# Bronze: readStream + writeStream + trigger + checkpoint
(spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{checkpoint_base}/bronze_schema")
    .load(source_path)
    .writeStream
    .option("checkpointLocation", f"{checkpoint_base}/bronze")
    .trigger(availableNow=True)
    .toTable("bronze_orders")
)

# Structured Streaming's default output modes (append, complete, update) don't support MERGE/upsert logic directly
# To do incremental upserts, you need foreachBatch: a callback function that receives each micro-batch as a DF
def upsert_to_silver(batch_df, batch_id):
    batch_df.createOrReplaceTempView("updates")
    # run an SQL merge statement manually
    batch_df.sparkSession.sql("""
        MERGE INTO silver_orders AS target
        USING updates AS source
        ON target.order_id = source.order_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

(spark.readStream
    .table("bronze_orders")
    .writeStream
    .foreachBatch(upsert_to_silver)
    .option("checkpointLocation", f"{checkpoint_base}/silver")
    .trigger(availableNow=True)
    .start()
)
