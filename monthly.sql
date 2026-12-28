-- Generated LakeFlow events, with event_day mapped from the CSV day column.
WITH ranked AS (
  SELECT event_id, event_day, region, product, units, unit_price_cents,
         ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY source_row) AS rn
  FROM staged_events
  WHERE event_id <> '' AND customer_id <> ''
    AND units > 0 AND unit_price_cents > 0
    AND region IN ('North','South','East','West')
    AND product IN ('Cloud','Analytics','Support')
)
SELECT substr(event_day,1,7) AS month_key, region, product, count(*) AS events,
       sum(units) AS units, sum(units * unit_price_cents) AS revenue_cents
FROM ranked WHERE rn=1
GROUP BY substr(event_day,1,7), region, product
ORDER BY month_key, region, product;
