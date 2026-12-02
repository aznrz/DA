<div align="center">

# 🏷️ RFM-сегментация клиентов

**Делим клиентов на группы по давности, частоте и сумме покупок, чтобы понять, с кем и как работать**

![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![NTILE](https://img.shields.io/badge/NTILE-555555?style=for-the-badge)
![Window Functions](https://img.shields.io/badge/Window%20Functions-555555?style=for-the-badge)

[⬅ Все SQL-кейсы](../README.md) · [📄 query.sql](query.sql) · [🗃 Данные](../data/)

</div>

---

## 📌 Задача

Одна рассылка для всех клиентов не работает: новичку, постоянному покупателю и тому, кто пропал полгода назад, нужны разные предложения. RFM делит клиентов по трём признакам:

| Буква | Признак | Как считаем | Лучше, когда |
|:-:|---|---|---|
| **R** | Recency, давность | Дней от последней покупки до 01.01.2025 | меньше |
| **F** | Frequency, частота | Число успешных заказов | больше |
| **M** | Monetary, деньги | Сумма успешных заказов | больше |

Каждый признак превращается в оценку от 1 до 5, а сочетание оценок даёт сегмент.

---

## 1. Сегменты и их вклад в выручку

```sql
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
```

### Как это работает

- **R и M — через `NTILE(5)`**: функция делит клиентов на 5 равных по численности групп. Для R сортировка идёт по убыванию давности, поэтому самые недавние получают 5.
- **F — через пороги, а не `NTILE`.** У 27% клиентов ровно 1 заказ, у многих 2 или 3. `NTILE` разрезал бы одинаковых клиентов по разным оценкам случайным образом, а пороги дают одинаковую оценку одинаковому поведению.
- **`user_id` во втором ключе сортировки** делает результат воспроизводимым: при равных значениях порядок всегда одинаковый.
- **`SUM(COUNT(*)) OVER ()`** — оконная функция поверх агрегата: итог по всем сегментам без отдельного подзапроса. Так в одном `SELECT` считаются доли от целого.

| Сегмент | Правило | Смысл |
|---|---|---|
| Champions | R ≥ 4, F ≥ 4 | Покупают часто и недавно |
| Loyal | R ≥ 3, F ≥ 3 | Стабильно возвращаются |
| New / Promising | R ≥ 4, F ≤ 2 | Недавно пришли, пока мало покупок |
| At Risk | R ≤ 2, F ≥ 3 | Покупали много, но давно пропали |
| Need Attention | R = 3, F ≤ 2 | Остывают |
| Hibernating | остальные | Давно и мало |

### Результат

| segment | customers | customers_pct | revenue_pct | avg_recency_days | avg_orders | avg_check |
|---|---:|---:|---:|---:|---:|---:|
| Loyal | 266 | 22.4 | 31.3 | 26 | 3.8 | 39.43 |
| At Risk | 201 | 16.9 | 25.3 | 139 | 3.9 | 40.41 |
| Hibernating | 274 | 23.1 | 13.2 | 169 | 1.5 | 40.33 |
| Champions | 67 | 5.6 | 11.9 | 13 | 5.7 | 39.18 |
| New / Promising | 248 | 20.9 | 11.7 | 12 | 1.5 | 39.62 |
| Need Attention | 130 | 11 | 6.6 | 45 | 1.5 | 42.93 |

### Что видно

- **Loyal** — 22,4% клиентов и почти треть выручки (31,3%). Это основа бизнеса.
- **At Risk — главная зона потерь**: 16,9% клиентов, которые принесли 25,3% выручки, в среднем по 3,9 заказа, но не покупали уже 139 дней. Возвращать их дешевле, чем привлекать новых, и с них стоит начинать реактивацию.
- **Champions** — всего 5,6% клиентов, но 11,9% выручки.
- **Средний чек почти одинаковый во всех сегментах (39–43).** Сегменты различаются частотой покупок, а не суммой чека. Значит, рост нужно искать в повторных покупках, а не в увеличении корзины.

---

## 2. Карта R × F

```sql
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
```

### Как это работает

`COUNT(*) FILTER (WHERE r_score = k)` раскладывает клиентов по столбцам: строки — оценка частоты, столбцы — оценка давности. Получается тепловая карта, которую удобно перенести в BI.

### Результат

| f_score | r1 | r2 | r3 | r4 | r5 |
|---:|---:|---:|---:|---:|---:|
| 5 | 0 | 2 | 3 | 4 | 1 |
| 4 | 22 | 31 | 37 | 31 | 31 |
| 3 | 58 | 88 | 67 | 85 | 74 |
| 2 | 79 | 61 | 65 | 64 | 60 |
| 1 | 79 | 55 | 65 | 53 | 71 |

### Что видно

- Левый верхний угол (часто покупали, но давно: F 3–4 при R 1–2) — это **At Risk**, почти 200 клиентов.
- Правый нижний угол (недавно пришли, 1–2 заказа) — новички. Их задача — сделать вторую покупку и подняться выше по карте.
- В строке F = 5 нет ни одного клиента с R = 1: самые активные покупатели не уходят надолго.

---

## 💡 Приёмы SQL в кейсе

| Приём | Зачем |
|---|---|
| `NTILE(5) OVER (ORDER BY …)` | Квинтили по давности и сумме |
| Пороги через `CASE` | Оценка частоты без случайного деления одинаковых значений |
| Второй ключ сортировки | Воспроизводимый результат |
| `SUM(агрегат) OVER ()` | Доли от общего итога в одном запросе |
| `COUNT(*) FILTER` | Матрица R × F |
