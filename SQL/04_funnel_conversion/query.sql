-- =============================================================
-- Кейс 04. Воронка конверсии новых пользователей
-- Диалект: PostgreSQL. Данные: ../data (schema.sql)
-- =============================================================

-- Запрос 1. Воронка первой недели: сколько новичков дошло до каждого шага за 7 дней после регистрации
WITH
steps AS (                      -- справочник шагов в нужном порядке
  SELECT * FROM (VALUES
      (1, 'visit'),
      (2, 'view_product'),
      (3, 'add_to_cart'),
      (4, 'checkout'),
      (5, 'purchase')
  ) AS s(step_no, event_type)
),
cohort AS (                     -- только те, кто успел прожить полную неделю до конца данных
  SELECT user_id, signup_date
  FROM users
  WHERE signup_date <= DATE '2024-12-24'
),
first_week AS (                 -- самый дальний шаг каждого новичка за 7 дней
  SELECT c.user_id, MAX(s.step_no) AS max_step
  FROM cohort c
  JOIN events e ON e.user_id = c.user_id
               AND e.event_ts >= c.signup_date
               AND e.event_ts <  c.signup_date + 7
  JOIN steps s ON s.event_type = e.event_type
  GROUP BY c.user_id
),
reached AS (                    -- дошёл до шага N = максимальный шаг >= N
  SELECT s.step_no, s.event_type,
         COUNT(f.user_id) AS users
  FROM steps s
  LEFT JOIN first_week f ON f.max_step >= s.step_no
  GROUP BY s.step_no, s.event_type
)
SELECT step_no,
       event_type,
       users,
       ROUND(100.0 * users / LAG(users) OVER (ORDER BY step_no), 1)         AS conv_from_prev_pct,
       ROUND(100.0 * users / FIRST_VALUE(users) OVER (ORDER BY step_no), 1) AS conv_from_start_pct
FROM reached
ORDER BY step_no;


-- Запрос 2. Та же воронка по каналам привлечения: где теряем людей
WITH
cohort AS (
  SELECT user_id, signup_date, channel
  FROM users
  WHERE signup_date <= DATE '2024-12-24'
),
first_week AS (
  SELECT c.user_id, c.channel,
         MAX(CASE e.event_type WHEN 'visit'        THEN 1
                               WHEN 'view_product' THEN 2
                               WHEN 'add_to_cart'  THEN 3
                               WHEN 'checkout'     THEN 4
                               WHEN 'purchase'     THEN 5 END) AS max_step
  FROM cohort c
  JOIN events e ON e.user_id = c.user_id
               AND e.event_ts >= c.signup_date
               AND e.event_ts <  c.signup_date + 7
  GROUP BY c.user_id, c.channel
)
SELECT channel,
       COUNT(*)                                                                  AS visitors,
       ROUND(100.0 * COUNT(*) FILTER (WHERE max_step >= 3) / COUNT(*), 1)         AS to_cart_pct,
       ROUND(100.0 * COUNT(*) FILTER (WHERE max_step >= 5)
                   / NULLIF(COUNT(*) FILTER (WHERE max_step >= 3), 0), 1)         AS cart_to_purchase_pct,
       ROUND(100.0 * COUNT(*) FILTER (WHERE max_step >= 5) / COUNT(*), 1)         AS visit_to_purchase_pct
FROM first_week
GROUP BY channel
ORDER BY visit_to_purchase_pct DESC;


-- Запрос 3. Сколько дней проходит от регистрации до первой покупки
WITH first_order AS (
  SELECT user_id, MIN(order_ts)::date AS first_order_date
  FROM orders
  WHERE status = 'completed'
  GROUP BY user_id
)
SELECT u.channel,
       COUNT(*)                                       AS signups,
       COUNT(f.user_id)                               AS buyers,
       ROUND(100.0 * COUNT(f.user_id) / COUNT(*), 1)  AS buyers_pct,
       PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY f.first_order_date - u.signup_date) AS median_days,
       PERCENTILE_DISC(0.9) WITHIN GROUP (ORDER BY f.first_order_date - u.signup_date) AS p90_days
FROM users u
LEFT JOIN first_order f USING (user_id)
GROUP BY u.channel
ORDER BY buyers_pct DESC;
