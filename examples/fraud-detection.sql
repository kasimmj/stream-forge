-- ─── Real-Time Fraud Detection Pipeline ─────────────────────────
-- Streams payment events, flags suspicious patterns, alerts in <100ms.

-- 1. Define the source stream from payments topic
CREATE STREAM payments (
  payment_id   STRING KEY,
  user_id      STRING,
  card_last4   STRING,
  amount       DECIMAL(12,2),
  currency     STRING,
  country      STRING,
  ts           TIMESTAMP
) WITH (
  KAFKA_TOPIC='payments',
  VALUE_FORMAT='AVRO',
  TIMESTAMP='ts'
);

-- 2. Velocity attack: > 5 payments in 1 minute from same user
CREATE STREAM velocity_alerts AS
SELECT
  user_id,
  COUNT(*) AS payment_count,
  COLLECT_LIST(payment_id) AS payment_ids,
  LATEST_BY_OFFSET(ts) AS last_payment_ts
FROM payments
WINDOW TUMBLING (SIZE 1 MINUTE)
GROUP BY user_id
HAVING COUNT(*) > 5
EMIT CHANGES;

-- 3. Geographic anomaly: same user paying from 2+ countries in 10 min
CREATE STREAM geo_alerts AS
SELECT
  user_id,
  COLLECT_SET(country) AS countries,
  COLLECT_LIST(payment_id) AS payment_ids
FROM payments
WINDOW TUMBLING (SIZE 10 MINUTES)
GROUP BY user_id
HAVING COUNT(DISTINCT country) >= 2
EMIT CHANGES;

-- 4. High-value transaction outside user's normal range
CREATE TABLE user_avg_amount AS
SELECT
  user_id,
  AVG(amount) AS avg_amount,
  STDDEV(amount) AS std_amount
FROM payments
WINDOW TUMBLING (SIZE 7 DAYS)
GROUP BY user_id
EMIT CHANGES;

CREATE STREAM high_value_alerts AS
SELECT
  p.payment_id,
  p.user_id,
  p.amount,
  u.avg_amount,
  (p.amount - u.avg_amount) / NULLIF(u.std_amount, 0) AS z_score
FROM payments p
LEFT JOIN user_avg_amount u ON p.user_id = u.user_id
WHERE u.std_amount IS NOT NULL
  AND ABS((p.amount - u.avg_amount) / u.std_amount) > 3
EMIT CHANGES;

-- 5. Union all alerts into a single feed
CREATE STREAM fraud_alerts AS
SELECT 'velocity' AS alert_type, user_id, payment_ids FROM velocity_alerts
UNION ALL
SELECT 'geographic' AS alert_type, user_id, payment_ids FROM geo_alerts
UNION ALL
SELECT 'high_value' AS alert_type, user_id, ARRAY[payment_id] AS payment_ids
FROM high_value_alerts
EMIT CHANGES;

-- 6. fraud_alerts topic is now consumable by your alert webhook / Slack sink
