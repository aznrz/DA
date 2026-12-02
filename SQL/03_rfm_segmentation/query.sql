-- =============================================================
-- Кейс 03. RFM-сегментация клиентов
-- Диалект: PostgreSQL. Данные: ../data (schema.sql)
-- =============================================================

-- Запрос 1. Сегменты: сколько клиентов, какую выручку приносят, какой у них профиль
WITH
rfm_raw AS (                    -- R, F, M на дату среза 2025-01-01
  SELECT user_id,
         DATE '2025-01-01' - MAX(order_ts)::date AS recency_days,
         COUNT(*)                                AS frequency,
         SUM(amount)                             AS monetary
  FROM orders
  WHERE status = 'completed'
  GROUP BY user_id
),
rfm_scores AS (                 -- оценки 1–5
  SELECT *,
         NTILE(5) OVER (ORDER BY recency_days DESC, user_id) AS r_score,  -- недавно = 5
         CASE WHEN frequency >= 8 THEN 5
              WHEN frequency >= 5 THEN 4
              WHEN frequency >= 3 THEN 3
              WHEN frequency  = 2 THEN 2
              ELSE 1 END                                     AS f_score,  -- пороги вместо NTILE: много одинаковых значений
         NTILE(5) OVER (ORDER BY monetary, user_id)          AS m_score
  FROM rfm_raw
),
segments AS (
  SELECT *,
         CASE
           WHEN r_score >= 4 AND f_score >= 4                 THEN 'Champions'
           WHEN r_score >= 3 AND f_score >= 3                 THEN 'Loyal'
           WHEN r_score >= 4 AND f_score <= 2                 THEN 'New / Promising'
           WHEN r_score <= 2 AND f_score >= 3                 THEN 'At Risk'
           WHEN r_score  = 3 AND f_score <= 2                 THEN 'Need Attention'
           ELSE                                                    'Hibernating'
         END AS segment
  FROM rfm_scores
)
SELECT segment,
       COUNT(*)                                                    AS customers,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1)          AS customers_pct,
       ROUND(100.0 * SUM(monetary) / SUM(SUM(monetary)) OVER (), 1) AS revenue_pct,
       ROUND(AVG(recency_days))                                    AS avg_recency_days,
       ROUND(AVG(frequency), 1)                                    AS avg_orders,
       ROUND(SUM(monetary) / SUM(frequency), 2)                    AS avg_check
FROM segments
GROUP BY segment
ORDER BY revenue_pct DESC;


-- Запрос 2. Карта R × F: сколько клиентов в каждой клетке
WITH
rfm_raw AS (
  SELECT user_id,
         DATE '2025-01-01' - MAX(order_ts)::date AS recency_days,
         COUNT(*)                                AS frequency
  FROM orders
  WHERE status = 'completed'
  GROUP BY user_id
),
rfm_scores AS (
  SELECT NTILE(5) OVER (ORDER BY recency_days DESC, user_id) AS r_score,
         CASE WHEN frequency >= 8 THEN 5
              WHEN frequency >= 5 THEN 4
              WHEN frequency >= 3 THEN 3
              WHEN frequency  = 2 THEN 2
              ELSE 1 END                                     AS f_score
  FROM rfm_raw
)
SELECT f_score,
       COUNT(*) FILTER (WHERE r_score = 1) AS r1,
       COUNT(*) FILTER (WHERE r_score = 2) AS r2,
       COUNT(*) FILTER (WHERE r_score = 3) AS r3,
       COUNT(*) FILTER (WHERE r_score = 4) AS r4,
       COUNT(*) FILTER (WHERE r_score = 5) AS r5
FROM rfm_scores
GROUP BY f_score
ORDER BY f_score DESC;
