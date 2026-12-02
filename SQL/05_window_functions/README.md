<div align="center">

# 🪟 Оконные функции в анализе продаж

**Рост к прошлому месяцу, накопленный итог, скользящее среднее, топ-N в группе и интервал между покупками**

![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Window Functions](https://img.shields.io/badge/Window%20Functions-555555?style=for-the-badge)
![generate_series](https://img.shields.io/badge/generate__series-555555?style=for-the-badge)

[⬅ Все SQL-кейсы](../README.md) · [📄 query.sql](query.sql) · [🗃 Данные](../data/)

</div>

---

## 📌 Задача

Четыре вопроса, которые постоянно задают аналитику продаж. Обычный `GROUP BY` на них не отвечает, а оконные функции решают каждый одним запросом.

| # | Вопрос | Функция |
|:-:|---|---|
| 1 | Как растёт выручка месяц к месяцу и сколько набрали с начала года? | `LAG`, `SUM() OVER` с рамкой |
| 2 | Какой тренд, если убрать дневной шум? | `AVG() OVER (ROWS 6 PRECEDING)` |
| 3 | Кто лучшие клиенты в каждой стране? | `DENSE_RANK() OVER (PARTITION BY)` |
| 4 | Через сколько дней клиенты покупают снова? | `LAG() OVER (PARTITION BY)` |

> **Оконная функция** считает значение по группе строк, но, в отличие от `GROUP BY`, не сворачивает их: каждая строка остаётся на месте и получает дополнительный столбец.

---

## 1. Выручка по месяцам: MoM и накопленный итог

```sql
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
```

### Как это работает

- **`WINDOW w AS (ORDER BY month)`** задаёт окно один раз, и дальше на него ссылаются несколько функций. Запрос короче и без повторов.
- **`LAG(revenue) OVER w`** берёт выручку предыдущего месяца. У января предыдущего нет, поэтому получается `NULL`, и прирост пустой.
- **`ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`** — рамка «от начала до текущей строки», то есть накопленный итог.
- **`SUM(revenue) OVER ()`** с пустым окном даёт итог за весь год в каждой строке, и доля считается без подзапроса.

### Результат

| month | revenue | mom_growth_pct | revenue_ytd | share_of_year_pct |
|---|---:|---:|---:|---:|
| 2024-01 | 2684.95 | — | 2684.95 | 2.1 |
| 2024-02 | 3809.07 | 41.9 | 6494.02 | 3 |
| 2024-03 | 4901.52 | 28.7 | 11395.54 | 3.9 |
| 2024-04 | 8611.41 | 75.7 | 20006.95 | 6.8 |
| 2024-05 | 7432.57 | -13.7 | 27439.52 | 5.9 |
| 2024-06 | 9764.59 | 31.4 | 37204.11 | 7.7 |
| 2024-07 | 9536.23 | -2.3 | 46740.34 | 7.5 |
| 2024-08 | 11463.39 | 20.2 | 58203.73 | 9.1 |
| 2024-09 | 12379.31 | 8 | 70583.04 | 9.8 |
| 2024-10 | 12235.08 | -1.2 | 82818.12 | 9.7 |
| 2024-11 | 19430.39 | 58.8 | 102248.51 | 15.4 |
| 2024-12 | 24080.84 | 23.9 | 126329.35 | 19.1 |

### Что видно

- Выручка выросла почти в 9 раз: с 2 685 в январе до 24 081 в декабре. Растёт база клиентов.
- **Ноябрь (+58,8%) и декабрь вместе дают 34,5% годовой выручки.** Под этот период нужно заранее планировать запасы и рекламу.
- Минус в мае, июле и октябре — обычные колебания на фоне общего роста. Поэтому по одному месяцу выводы не делают, а смотрят на тренд (запрос 2).

---

## 2. Скользящее среднее за 7 дней

```sql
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
```

### Как это работает

- **`generate_series`** строит календарь на каждый день года. Без него дни без продаж просто выпали бы, и «7 строк назад» перестало бы означать «7 дней назад».
- **`LEFT JOIN` + `COALESCE(…, 0)`**: день без продаж попадает в расчёт с выручкой 0, а не пропадает.
- **`ROWS BETWEEN 6 PRECEDING AND CURRENT ROW`** — окно из текущего дня и шести предыдущих.

### Результат

| day | revenue | ma_7d |
|---:|---:|---:|
| 2024-12-18 | 587.65 | 708.83 |
| 2024-12-19 | 697.37 | 720.66 |
| 2024-12-20 | 984.84 | 781.32 |
| 2024-12-21 | 1018.11 | 801.14 |
| 2024-12-22 | 874.29 | 862.44 |
| 2024-12-23 | 1001.02 | 884.76 |
| 2024-12-24 | 841.73 | 857.86 |
| 2024-12-25 | 1095.93 | 930.47 |
| 2024-12-26 | 709.98 | 932.27 |
| 2024-12-27 | 956.64 | 928.24 |
| 2024-12-28 | 729.14 | 886.96 |
| 2024-12-29 | 1055.74 | 912.88 |
| 2024-12-30 | 837.53 | 889.53 |
| 2024-12-31 | 1519.16 | 986.3 |

### Что видно

Дневная выручка скачет от 588 до 1 519, а скользящее среднее плавно растёт с 709 до 986. По нему видно, что рост в конце декабря устойчивый, а не случайный всплеск одного дня.

---

## 3. Топ-3 клиента в каждой стране

```sql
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
```

### Как это работает

- **`PARTITION BY country`** запускает нумерацию заново для каждой страны. Получается «топ-N внутри группы», что обычным `LIMIT` не сделать.
- **`DENSE_RANK`** при равной выручке даёт одинаковое место и не пропускает следующее: 1, 1, 2. У `ROW_NUMBER` один из равных клиентов выпал бы случайно.
- Оконные функции нельзя использовать прямо в `WHERE`, поэтому ранжирование вынесено в CTE `ranked`, а фильтр `rnk <= 3` стоит снаружи.

### Результат

| country | rnk | user_id | orders | revenue | share_of_country_pct |
|---|---:|---:|---:|---:|---:|
| Kazakhstan | 1 | 36 | 10 | 486.59 | 0.59 |
| Kazakhstan | 2 | 911 | 8 | 478.75 | 0.58 |
| Kazakhstan | 3 | 907 | 9 | 455.45 | 0.55 |
| Kyrgyzstan | 1 | 1057 | 7 | 266.61 | 2.1 |
| Kyrgyzstan | 2 | 653 | 6 | 229.64 | 1.81 |
| Kyrgyzstan | 3 | 1935 | 5 | 225.83 | 1.78 |
| Uzbekistan | 1 | 459 | 9 | 329.09 | 1.06 |
| Uzbekistan | 2 | 204 | 7 | 258.11 | 0.83 |
| Uzbekistan | 3 | 1341 | 8 | 244.94 | 0.79 |

### Что видно

Даже самый крупный клиент даёт меньше 1% выручки Казахстана и 2,1% выручки Кыргызстана. Бизнес не зависит от отдельных покупателей, и уход любого из них не станет проблемой.

---

## 4. Интервал между покупками

```sql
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
```

### Как это работает

- **`LAG(…) OVER (PARTITION BY user_id ORDER BY order_ts)`** для каждого заказа находит предыдущий заказ того же клиента. Разница дат — интервал в днях.
- У первой покупки клиента предыдущей нет, `LAG` возвращает `NULL`, и такие строки отбрасываются.
- Рядом считаются среднее и медиана, чтобы увидеть форму распределения.

### Результат

| channel | repeat_orders | avg_days | median_days |
|---|---:|---:|---:|
| ads | 309 | 41.5 | 23 |
| referral | 496 | 40.1 | 24 |
| organic | 785 | 42.2 | 25 |
| social | 382 | 46 | 25 |

### Что видно

- **Медиана 23–25 дней во всех каналах**: половина повторных покупок случается меньше чем через месяц. Напоминание о повторной покупке логично отправлять на 3–4-й неделе.
- Среднее (40–46 дней) почти вдвое больше медианы. Небольшая часть клиентов возвращается через несколько месяцев и тянет среднее вверх. Поэтому для интервалов правильнее брать медиану.

---

## 💡 Приёмы SQL в кейсе

| Приём | Зачем |
|---|---|
| `WINDOW w AS (…)` | Одно окно для нескольких функций |
| `LAG` | Сравнение с предыдущей строкой: MoM, интервалы |
| Рамка `ROWS BETWEEN …` | Накопленный итог и скользящее среднее |
| `generate_series` + `LEFT JOIN` | Календарь без пропущенных дней |
| `DENSE_RANK() OVER (PARTITION BY …)` | Топ-N внутри каждой группы |
| `SUM() OVER ()` | Доля от общего итога |
