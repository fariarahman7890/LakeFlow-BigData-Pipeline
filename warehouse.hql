-- Set input_dir to an isolated HDFS directory containing staged.tsv only.
CREATE EXTERNAL TABLE IF NOT EXISTS staged_events (
  source_row BIGINT, event_id STRING, event_day STRING, customer_id STRING,
  region STRING, product STRING, units BIGINT, unit_price_cents BIGINT
) ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE LOCATION '${hivevar:input_dir}';
