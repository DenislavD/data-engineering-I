-- Working with JSON (String, Struct, Variant)

-- STRUCT column type
SELECT schema_of_json('sample-json-string') as schema_;
-- returns STRUCT< name: STRING, ... >
SELECT from_json(json_string_column, schema_) as json_struct_column FROM table;

-- base64 encode/decode
SELECT
key AS encoded_key -- string
unbase64(key) AS decoded_key -- binary format
CAST(unbase64(key) AS STRING) AS decoded_key, -- decoded string

SELECT * EXCEPT (column1,)

SELECT decoded_value:device  -- string and variant
SELECT decoded_value.device, -- struct
decoded_value['items'] as itemZ,
array_size(itemz) AS number_elements_in_array -- Can use the itemz column already here!
explode(decoded_value.itemz) AS item_in_array -- creates a new row for each element
explode_outer() -- creates a row for NULL with NULL

-- VARIANT column type: needs DB Runtime > 15.4
parse_json(decoded_value) AS json_variant_value


-- Lab: Load JSON column and flatten it with struct
CREATE TABLE IF NOT EXISTS lab13_lab_kafka_events_flattened AS
    SELECT key, timestamp,
    -- alternative with Variant: parse_json(decoded_value)
    from_json(decoded_value, schema_of_json(
        '{"user_id": "user_3481", "event_type": "click", "event_timestamp": "2026-12-16T13:50:03.895786", "items": [{"item_id": "item_828", "quantity": 4, "price_usd": 27.54}, {"item_id": "item_523", "quantity": 2, "price_usd": 34.0}, {"item_id": "item_839", "quantity": 5, "price_usd": 47.14}]}'
    )) as value_struct,
    value_struct.user_id,
    value_struct.event_type,
    CAST(value_struct.event_timestamp AS timestamp),
    value_struct.items
    FROM lab13_lab_kafka_events_raw;

SELECT * FROM lab13_lab_kafka_events_flattened_struct;


-- MERGE (WITH SCHEMA EVOLUTION) INTO SYNTAX    - upserts
MERGE INTO target_table target
USING source_table source -- contains the changed rows only!
ON target.id = source.id

WHEN MATCHED AND source.status = 'update' THEN
  UPDATE SET
    target.email = source.email,
    target.status = source.status

WHEN MATCHED AND source.status = 'delete' THEN
  DELETE

WHEN NOT MATCHED THEN
  INSERT (id, first_name, email, sign_up_date, status)
  VALUES (source.id, source.first_name, source.email, source.sign_up_date, source.status);
