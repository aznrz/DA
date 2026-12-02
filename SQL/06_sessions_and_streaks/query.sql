-- =============================================================
-- Кейс 06. Сессии и серии: задача gaps & islands
-- Диалект: PostgreSQL. Данные: ../data (schema.sql)
-- =============================================================

-- Запрос 1. Сессии из сырых событий: новая сессия после 30 минут тишины
WITH
flagged AS (                    -- 1, если это первое событие новой сессии
  SELECT *,
         CASE WHEN event_ts - LAG(event_ts) OVER (PARTITION BY user_id ORDER BY event_ts)
                   <= INTERVAL '30 minutes'
              THEN 0 ELSE 1 END AS is_new_session
  FROM events
),
numbered AS (                   -- накопленная сумма флагов = номер сессии пользователя
  SELECT *,
         SUM(is_new_session) OVER (PARTITION BY user_id ORDER BY event_ts
                                   ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS session_no
  FROM flagged
),
sessions AS (
  SELECT user_id, session_no,
         MIN(event_ts)                                    AS started_at,
         EXTRACT(EPOCH FROM MAX(event_ts) - MIN(event_ts)) / 60.0 AS duration_min,
         COUNT(*)                                         AS events,
         MAX(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS has_purchase
  FROM numbered
  GROUP BY user_id, session_no
)
SELECT COUNT(*)                                               AS sessions,
       COUNT(DISTINCT user_id)                                AS users,
       ROUND(COUNT(*) * 1.0 / COUNT(DISTINCT user_id), 1)     AS sessions_per_user,
       ROUND(AVG(events), 1)                                  AS avg_events,
       ROUND(AVG(duration_min), 1)                            AS avg_duration_min,
       ROUND(100.0 * SUM(has_purchase) / COUNT(*), 1)         AS session_conversion_pct
FROM sessions;


-- Запрос 2. Самая длинная серия месяцев подряд с покупкой у каждого клиента
WITH
active_months AS (              -- уникальные месяцы с покупкой, номер месяца как число
  SELECT DISTINCT user_id,
         (EXTRACT(YEAR FROM order_ts) * 12 + EXTRACT(MONTH FROM order_ts))::int AS month_idx
  FROM orders
  WHERE status = 'completed'
),
islands AS (                    -- месяц минус порядковый номер одинаков внутри серии подряд
  SELECT user_id, month_idx,
         month_idx - ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY month_idx) AS island_id
  FROM active_months
),
streaks AS (
  SELECT user_id, island_id, COUNT(*) AS streak_len
  FROM islands
  GROUP BY user_id, island_id
),
best AS (
  SELECT user_id, MAX(streak_len) AS longest_streak
  FROM streaks
  GROUP BY user_id
)
SELECT longest_streak                                       AS months_in_a_row,
       COUNT(*)                                             AS customers,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1)   AS customers_pct
FROM best
GROUP BY longest_streak
ORDER BY longest_streak;
