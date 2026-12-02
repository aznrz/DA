-- =============================================================
-- Кейс 05. Оконные функции в анализе продаж
-- Диалект: PostgreSQL. Данные: ../data (schema.sql)
-- =============================================================

-- Запрос 1. Выручка по месяцам: рост к прошлому месяцу, накопленный итог, доля года
WITH monthly AS (
  SELECT DATE_TRUNC('month', order_ts)::date AS month,
         SUM(amount)                         AS revenue
  FROM orders
  WHERE status = 'completed'
  GROUP BY 1
)
SELECT TO_CHAR(month, 'YYYY-MM')                                                AS month,
       revenue,
       ROUND(100.0 * (revenue - LAG(revenue) OVER w) / LAG(revenue) OVER w, 1) AS mom_growth_pct,
       SUM(revenue) OVER (w ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)  AS revenue_ytd,
       ROUND(100.0 * revenue / SUM(revenue) OVER (), 1)                         AS share_of_year_pct
FROM monthly
WINDOW w AS (ORDER BY month)
ORDER BY month;


-- Запрос 2. Скользящее среднее за 7 дней (последние 2 недели года)
WITH
calendar AS (                   -- все дни года, даже без продаж
  SELECT day::date AS day
  FROM generate_series(DATE '2024-01-01', DATE '2024-12-31', INTERVAL '1 day') AS t(day)
),
daily AS (
  SELECT order_ts::date AS day, SUM(amount) AS revenue
  FROM orders
  WHERE status = 'completed'
  GROUP BY 1
),
smoothed AS (
  SELECT c.day,
         COALESCE(d.revenue, 0)                                            AS revenue,
         ROUND(AVG(COALESCE(d.revenue, 0))
               OVER (ORDER BY c.day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS ma_7d
  FROM calendar c
  LEFT JOIN daily d USING (day)
)
SELECT *
FROM smoothed
WHERE day >= DATE '2024-12-18'
ORDER BY day;


-- Запрос 3. Топ-3 клиента в каждой стране и их доля в выручке страны
WITH
customer_revenue AS (
  SELECT u.country, o.user_id, SUM(o.amount) AS revenue, COUNT(*) AS orders
  FROM orders o
  JOIN users u USING (user_id)
  WHERE o.status = 'completed'
  GROUP BY u.country, o.user_id
),
ranked AS (
  SELECT *,
         DENSE_RANK() OVER (PARTITION BY country ORDER BY revenue DESC)          AS rnk,
         ROUND(100.0 * revenue / SUM(revenue) OVER (PARTITION BY country), 2)    AS share_of_country_pct
  FROM customer_revenue
)
SELECT country, rnk, user_id, orders, revenue, share_of_country_pct
FROM ranked
WHERE rnk <= 3
ORDER BY country, rnk;


-- Запрос 4. Через сколько дней клиенты покупают снова
WITH gaps AS (
  SELECT o.user_id,
         o.order_ts::date - LAG(o.order_ts::date) OVER (PARTITION BY o.user_id ORDER BY o.order_ts) AS days_since_prev
  FROM orders o
  WHERE o.status = 'completed'
)
SELECT u.channel,
       COUNT(*)                                                     AS repeat_orders,
       ROUND(AVG(days_since_prev), 1)                               AS avg_days,
       PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY days_since_prev) AS median_days
FROM gaps g
JOIN users u USING (user_id)
WHERE days_since_prev IS NOT NULL                -- у первой покупки нет предыдущей
GROUP BY u.channel
ORDER BY median_days;
