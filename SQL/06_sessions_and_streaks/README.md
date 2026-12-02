<div align="center">

# 🏝️ Сессии и серии: задача gaps & islands

**Собираем сессии из сырого потока событий и находим самые длинные серии активности клиентов**

![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Gaps & Islands](https://img.shields.io/badge/Gaps%20%26%20Islands-555555?style=for-the-badge)
![Window Functions](https://img.shields.io/badge/Window%20Functions-555555?style=for-the-badge)

[⬅ Все SQL-кейсы](../README.md) · [📄 query.sql](query.sql) · [🗃 Данные](../data/)

</div>

---

## 📌 Задача

**Gaps & islands** («пропуски и острова») — класс задач, где нужно найти непрерывные участки в последовательности: сессии на сайте, дни подряд без простоя, месяцы подряд с покупками. Это частый вопрос на собеседованиях, и решается он оконными функциями.

1. В таблице `events` нет номера сессии, только время каждого клика. Нужно собрать события в сессии.
2. Нужно узнать, сколько месяцев подряд клиенты покупают без перерыва.

---

## 1. Сессии из сырых событий

```sql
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
```

### Как это работает

Правило: **если между двумя событиями пользователя прошло больше 30 минут, начинается новая сессия.** Задача решается за три шага:

```
event_ts   пауза    is_new_session   session_no (накопленная сумма)
10:00      —        1                1
10:03      3 мин    0                1
10:07      4 мин    0                1
14:20      4 ч      1                2   ← пауза > 30 мин, новая сессия
14:22      2 мин    0                2
```

1. **`LAG(event_ts)`** находит время предыдущего события пользователя.
2. **Флаг `is_new_session`** равен 1, если пауза больше 30 минут или события до этого не было.
3. **Накопленная сумма флагов `SUM(...) OVER (ORDER BY ...)`** — номер сессии: она увеличивается ровно в тех местах, где начинается новая сессия.

Затем `GROUP BY user_id, session_no` превращает события в сессии с началом, длительностью и признаком покупки.

### Результат

| sessions | users | sessions_per_user | avg_events | avg_duration_min | session_conversion_pct |
|---:|---:|---:|---:|---:|---:|
| 14900 | 2000 | 7.5 | 3.3 | 9.4 | 23.2 |

### Что видно

- Почти 50 тысяч событий собрались в **14 900 сессий**, в среднем 7,5 на пользователя за год.
- Обычная сессия — 3,3 события и около 9 минут.
- **Покупкой заканчиваются 23,2% сессий.** Это конверсия сессий: в отличие от конверсии пользователей, она показывает, насколько хорошо сайт продаёт в каждом отдельном визите.

---

## 2. Самая длинная серия месяцев с покупками

```sql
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
```

### Как это работает

Главный приём gaps & islands: **номер элемента минус его порядковый номер одинаков внутри непрерывного участка.**

```
month_idx   ROW_NUMBER   month_idx − ROW_NUMBER = island_id
24290       1            24289   ┐
24291       2            24289   ├ серия из 3 месяцев
24292       3            24289   ┘
24295       4            24291   ┐ разрыв: новая серия
24296       5            24291   ┘
```

1. Месяц переводится в число (`год × 12 + месяц`), чтобы соседние месяцы отличались ровно на 1, в том числе декабрь и январь.
2. Пока месяцы идут подряд, `month_idx` и `ROW_NUMBER` растут одинаково, и разница не меняется. После пропуска разница увеличивается — начинается новый «остров».
3. `GROUP BY island_id` даёт длину каждой серии, `MAX` — лучшую серию клиента.

### Результат

| months_in_a_row | customers | customers_pct |
|---:|---:|---:|
| 1 | 732 | 61.7 |
| 2 | 357 | 30.1 |
| 3 | 80 | 6.7 |
| 4 | 13 | 1.1 |
| 5 | 3 | 0.3 |
| 6 | 1 | 0.1 |

### Что видно

- **61,7% покупателей ни разу не покупали два месяца подряд.** Для большинства покупки разовые или с перерывами.
- Серия из 4 месяцев и больше бывает только у **1,5%** клиентов. Это самые преданные покупатели, хорошие кандидаты в программу лояльности или подписку.
- Если превратить двухмесячную серию в трёхмесячную у тех 30%, кто уже покупал два месяца подряд, это заметно повысит удержание.

---

## 💡 Приёмы SQL в кейсе

| Приём | Зачем |
|---|---|
| `LAG` + сравнение с `INTERVAL` | Найти паузу между событиями |
| Флаг + накопленная `SUM() OVER` | Пронумеровать сессии |
| `значение − ROW_NUMBER()` | Найти непрерывные серии (острова) |
| Месяц как число `год × 12 + месяц` | Соседние месяцы через границу года |
| `EXTRACT(EPOCH FROM …)` | Длительность в минутах |
