-- Practice version. Replace my_project.mirakl_practice with your sandbox dataset.
CREATE TABLE IF NOT EXISTS `my_project.mirakl_practice.import` (
  data STRING, created_at TIMESTAMP
) PARTITION BY DATE(created_at);

CREATE TABLE IF NOT EXISTS `my_project.mirakl_practice.orders` (
  order_id STRING NOT NULL,
  marketplace_code STRING NOT NULL,
  order_state STRING,
  total_price NUMERIC,
  created_date TIMESTAMP,
  last_updated_date TIMESTAMP,
  order_lines ARRAY<STRUCT<
    order_line_id STRING,
    order_line_state STRING,
    quantity INT64,
    promotions ARRAY<STRUCT<deduced_amount NUMERIC>>
  >>,
  imported_at TIMESTAMP
) PARTITION BY DATE(created_date) CLUSTER BY marketplace_code, order_id;

MERGE `my_project.mirakl_practice.orders` AS target
USING (
  SELECT
    JSON_VALUE(data, '$.order_id') AS order_id,
    JSON_VALUE(data, '$.marketplace_code') AS marketplace_code,
    JSON_VALUE(data, '$.order_state') AS order_state,
    SAFE_CAST(JSON_VALUE(data, '$.total_price') AS NUMERIC) AS total_price,
    SAFE_CAST(JSON_VALUE(data, '$.created_date') AS TIMESTAMP) AS created_date,
    SAFE_CAST(JSON_VALUE(data, '$.last_updated_date') AS TIMESTAMP) AS last_updated_date,
    ARRAY(
      SELECT AS STRUCT
        JSON_VALUE(line, '$.order_line_id') AS order_line_id,
        JSON_VALUE(line, '$.order_line_state') AS order_line_state,
        SAFE_CAST(JSON_VALUE(line, '$.quantity') AS INT64) AS quantity,
        ARRAY(
          SELECT AS STRUCT SAFE_CAST(JSON_VALUE(promo, '$.deduced_amount') AS NUMERIC) AS deduced_amount
          FROM UNNEST(JSON_QUERY_ARRAY(line, '$.promotions')) AS promo
        ) AS promotions
      FROM UNNEST(JSON_QUERY_ARRAY(data, '$.order_lines')) AS line
    ) AS order_lines,
    created_at AS imported_at
  FROM `my_project.mirakl_practice.import`
  WHERE created_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 3 DAY)
  -- The same order is imported many times: keep only its newest version.
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY marketplace_code, order_id
    ORDER BY last_updated_date DESC, imported_at DESC) = 1
) AS source
ON target.marketplace_code = source.marketplace_code AND target.order_id = source.order_id
WHEN MATCHED AND source.last_updated_date >= target.last_updated_date THEN UPDATE SET
  order_state = source.order_state,
  total_price = source.total_price,
  last_updated_date = source.last_updated_date,
  order_lines = source.order_lines,
  imported_at = source.imported_at
WHEN NOT MATCHED THEN INSERT ROW;
