-- =============================================================
-- Кейс 02. Когортный анализ удержания
-- Диалект: PostgreSQL. Данные: ../data (schema.sql)
-- =============================================================

-- Запрос 1. Матрица удержания: доля клиентов когорты, купивших снова через N месяцев
WITH
paid AS (                       -- только успешные заказы, дата → первый день месяца
  SELECT user_id,
         DATE_TRUNC('month', order_ts)::date AS order_month
  FROM orders
  WHERE status = 'completed'
),
first_purchase AS (             -- когорта клиента = месяц его первой покупки
  SELECT user_id, MIN(order_month) AS cohort_month
  FROM paid
  GROUP BY user_id
),
activity AS (                   -- в какие месяцы клиент покупал и сколько месяцев прошло от когорты
  SELECT DISTINCT
         f.cohort_month,
         p.user_id,
         ( (EXTRACT(YEAR  FROM p.order_month) - EXTRACT(YEAR  FROM f.cohort_month)) * 12
         +  EXTRACT(MONTH FROM p.order_month) - EXTRACT(MONTH FROM f.cohort_month) )::int AS month_n
  FROM paid p
  JOIN first_purchase f USING (user_id)
),
cohort_counts AS (              -- сколько клиентов когорты активны в каждом месяце жизни
  SELECT cohort_month, month_n, COUNT(*) AS active_users
  FROM activity
  GROUP BY cohort_month, month_n
)
SELECT
    TO_CHAR(cohort_month, 'YYYY-MM')                                                AS cohort,
    MAX(active_users) FILTER (WHERE month_n = 0)                                    AS cohort_size,
    ROUND(100.0 * MAX(active_users) FILTER (WHERE month_n = 1) / MAX(active_users) FILTER (WHERE month_n = 0), 1) AS m1,
    ROUND(100.0 * MAX(active_users) FILTER (WHERE month_n = 2) / MAX(active_users) FILTER (WHERE month_n = 0), 1) AS m2,
    ROUND(100.0 * MAX(active_users) FILTER (WHERE month_n = 3) / MAX(active_users) FILTER (WHERE month_n = 0), 1) AS m3,
    ROUND(100.0 * MAX(active_users) FILTER (WHERE month_n = 4) / MAX(active_users) FILTER (WHERE month_n = 0), 1) AS m4,
    ROUND(100.0 * MAX(active_users) FILTER (WHERE month_n = 5) / MAX(active_users) FILTER (WHERE month_n = 0), 1) AS m5,
    ROUND(100.0 * MAX(active_users) FILTER (WHERE month_n = 6) / MAX(active_users) FILTER (WHERE month_n = 0), 1) AS m6
FROM cohort_counts
GROUP BY cohort_month
ORDER BY cohort_month;


-- Запрос 2. Удержание по каналам привлечения (только когорты, которые прожили 3+ месяца)
WITH
paid AS (
  SELECT user_id, DATE_TRUNC('month', order_ts)::date AS order_month
  FROM orders
  WHERE status = 'completed'
),
first_purchase AS (
  SELECT user_id, MIN(order_month) AS cohort_month
  FROM paid
  GROUP BY user_id
),
activity AS (
  SELECT DISTINCT
         p.user_id,
         ( (EXTRACT(YEAR  FROM p.order_month) - EXTRACT(YEAR  FROM f.cohort_month)) * 12
         +  EXTRACT(MONTH FROM p.order_month) - EXTRACT(MONTH FROM f.cohort_month) )::int AS month_n
  FROM paid p
  JOIN first_purchase f USING (user_id)
  WHERE f.cohort_month <= DATE '2024-09-01'          -- у когорты должно быть 3 полных месяца после покупки
),
per_user AS (                   -- флаги «вернулся в месяц 1 / 3» на каждого клиента
  SELECT user_id,
         MAX(CASE WHEN month_n = 1 THEN 1 ELSE 0 END) AS back_m1,
         MAX(CASE WHEN month_n = 3 THEN 1 ELSE 0 END) AS back_m3
  FROM activity
  GROUP BY user_id
)
SELECT u.channel,
       COUNT(*)                                AS customers,
       ROUND(100.0 * SUM(p.back_m1) / COUNT(*), 1) AS retention_m1_pct,
       ROUND(100.0 * SUM(p.back_m3) / COUNT(*), 1) AS retention_m3_pct
FROM per_user p
JOIN users u USING (user_id)
GROUP BY u.channel
ORDER BY retention_m3_pct DESC;
