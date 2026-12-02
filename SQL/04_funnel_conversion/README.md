<div align="center">

# 🔻 Воронка конверсии новых пользователей

**Где новички теряются на пути от первого визита до покупки и какой канал приводит покупателей**

![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![LAG](https://img.shields.io/badge/LAG%20%C2%B7%20FIRST__VALUE-555555?style=for-the-badge)
![Percentiles](https://img.shields.io/badge/Percentiles-555555?style=for-the-badge)

[⬅ Все SQL-кейсы](../README.md) · [📄 query.sql](query.sql) · [🗃 Данные](../data/)

</div>

---

## 📌 Задача

Пользователь проходит пять шагов: **визит → карточка товара → корзина → оформление → покупка**. На каждом шаге часть людей уходит. Нужно найти шаг с самыми большими потерями и сравнить каналы привлечения.

Смотрим на **первую неделю после регистрации**. Если взять весь год, почти каждый пользователь когда-нибудь дойдёт до покупки, и воронка ничего не покажет.

---

## 1. Воронка первой недели

```sql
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
```

### Как это работает

- **`VALUES` как справочник шагов** задаёт порядок воронки прямо в запросе, без отдельной таблицы.
- **Окно 7 дней** — условие в `JOIN`: событие не раньше регистрации и раньше, чем через 7 дней после неё.
- **Только полные недели**: пользователи, зарегистрированные после 24.12.2024, не успели прожить 7 дней до конца данных, поэтому их нет в расчёте.
- **«Дошёл до шага N» = максимальный шаг ≥ N.** Так воронка всегда сужается: тот, кто купил, учитывается и на всех предыдущих шагах.
- **`LAG`** даёт значение предыдущего шага (конверсия шага), **`FIRST_VALUE`** — значение первого шага (сквозная конверсия).

### Результат

| step_no | event_type | users | conv_from_prev_pct | conv_from_start_pct |
|---:|---|---:|---:|---:|
| 1 | visit | 1459 | — | 100 |
| 2 | view_product | 1185 | 81.2 | 81.2 |
| 3 | add_to_cart | 797 | 67.3 | 54.6 |
| 4 | checkout | 607 | 76.2 | 41.6 |
| 5 | purchase | 519 | 85.5 | 35.6 |

### Что видно

- За первую неделю покупает **35,6%** новичков, пришедших на сайт.
- **Самая большая потеря — между карточкой товара и корзиной**: дальше проходят только 67,3%, то есть каждый третий уходит. Сюда стоит направить первые улучшения: цена на виду, отзывы, доставка, кнопка «в корзину».
- После оформления заказа покупку завершают 85,5%. Проблем с оплатой не видно.

---

## 2. Воронка по каналам

```sql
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
```

### Как это работает

- `MAX(CASE …)` переводит название события в номер шага и находит самый дальний шаг пользователя.
- Каждая колонка — `COUNT(*) FILTER (WHERE …)` с нужным условием. Вся воронка по каналам собирается в одной таблице.
- **`NULLIF(…, 0)`** защищает от деления на ноль, если в канале никто не дошёл до корзины.

### Результат

| channel | visitors | to_cart_pct | cart_to_purchase_pct | visit_to_purchase_pct |
|---|---:|---:|---:|---:|
| referral | 216 | 66.7 | 73.6 | 49.1 |
| organic | 508 | 54.1 | 70.5 | 38.2 |
| social | 313 | 61.3 | 62 | 38 |
| ads | 422 | 44.1 | 53.8 | 23.7 |

### Что видно

- **Ads проваливается дважды**: до корзины доходят 44,1% (у referral 66,7%), а из корзины покупают 53,8%. В итоге 23,7% против 49,1%.
- Social хорошо доводит до корзины (61,3%), но там теряет людей. Возможно, это импульсный интерес без готовности купить.
- Referral лучший на всех шагах: рекомендация друга даёт и интерес, и доверие.

---

## 3. Время до первой покупки

```sql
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
```

### Как это работает

- **`LEFT JOIN`** сохраняет всех зарегистрированных, даже тех, кто так и не купил. Без него доля покупателей была бы всегда 100%.
- **Медиана и 90-й перцентиль** через `PERCENTILE_DISC … WITHIN GROUP`. Среднее здесь обманчиво: несколько человек, купивших через полгода, сильно его сдвинули бы.
- Разница двух дат в PostgreSQL — это число дней.

### Результат

| channel | signups | buyers | buyers_pct | median_days | p90_days |
|---|---:|---:|---:|---:|---:|
| referral | 293 | 229 | 78.2 | 7 | 40 |
| organic | 677 | 457 | 67.5 | 8 | 46 |
| social | 436 | 250 | 57.3 | 8 | 61 |
| ads | 594 | 250 | 42.1 | 10 | 56 |

### Что видно

- Хотя бы раз покупают **78,2%** пришедших по рекомендации и только **42,1%** пришедших из рекламы.
- Половина покупателей делает первый заказ за **7–10 дней**. Значит, приветственная серия писем и скидка на первую покупку должны работать именно в первые полторы недели.
- 90% покупателей укладываются в 40–61 день. Пользователя, который не купил за два месяца, можно считать холодным.

---

## 💡 Приёмы SQL в кейсе

| Приём | Зачем |
|---|---|
| `VALUES` как встроенная таблица | Порядок шагов воронки |
| Условие окна времени в `JOIN` | События первой недели |
| `LAG`, `FIRST_VALUE` | Конверсия шага и сквозная конверсия |
| `COUNT(*) FILTER`, `NULLIF` | Воронка по каналам в одной таблице, без деления на ноль |
| `PERCENTILE_DISC … WITHIN GROUP` | Медиана и перцентили вместо среднего |
