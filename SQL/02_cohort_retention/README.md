<div align="center">

# 📅 Когортный анализ удержания

**Сколько клиентов возвращаются через 1, 2, … 6 месяцев после первой покупки и какой канал приводит самых верных**

![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![CTE](https://img.shields.io/badge/CTE-555555?style=for-the-badge)
![FILTER](https://img.shields.io/badge/FILTER%20pivot-555555?style=for-the-badge)

[⬅ Все SQL-кейсы](../README.md) · [📄 query.sql](query.sql) · [🗃 Данные](../data/)

</div>

---

## 📌 Задача

Маркетинг тратит деньги на привлечение, но выручку приносят те, кто **покупает снова**. Нужно понять:

1. Какая доля клиентов возвращается через N месяцев после первой покупки?
2. Отличается ли удержание у разных каналов привлечения?

**Когорта** — это клиенты, совершившие первую покупку в одном и том же месяце. Сравнивать когорты честнее, чем всех клиентов сразу: у каждой когорты одинаковый «возраст».

---

## 1. Матрица удержания

```sql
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
```

### Как это работает

```
orders ─→ paid ─→ first_purchase (месяц 1-й покупки = когорта)
            │              │
            └──────┬───────┘
                   ↓
               activity      (клиент × месяц, month_n = месяцев от когорты)
                   ↓
             cohort_counts   (активных клиентов на каждый month_n)
                   ↓
          разворот в столбцы m1…m6 через FILTER
```

- **`DATE_TRUNC('month', …)`** приводит дату заказа к первому числу месяца.
- **`month_n`** — сколько месяцев прошло от когорты. Разницу считаем через год × 12 + месяц, потому что простое вычитание дат даёт дни, а не месяцы.
- **`DISTINCT` в `activity`**: если клиент купил дважды за месяц, он всё равно один активный клиент.
- **`MAX(...) FILTER (WHERE month_n = k)`** превращает строки в столбцы. Это стандартный SQL-способ сделать сводную таблицу без `PIVOT`.
- Удержание считаем от размера когорты (`month_n = 0`).

### Результат, %

| cohort | cohort_size | m1 | m2 | m3 | m4 | m5 | m6 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2024-01 | 54 | 25.9 | 22.2 | 16.7 | 14.8 | 24.1 | 11.1 |
| 2024-02 | 61 | 32.8 | 31.1 | 8.2 | 24.6 | 14.8 | 26.2 |
| 2024-03 | 68 | 38.2 | 26.5 | 22.1 | 16.2 | 19.1 | 16.2 |
| 2024-04 | 100 | 31 | 23 | 20 | 20 | 12 | 12 |
| 2024-05 | 80 | 35 | 23.8 | 26.3 | 25 | 16.3 | 21.3 |
| 2024-06 | 87 | 32.2 | 23 | 26.4 | 20.7 | 18.4 | 26.4 |
| 2024-07 | 105 | 26.7 | 21 | 21.9 | 28.6 | 32.4 | — |
| 2024-08 | 95 | 45.3 | 30.5 | 27.4 | 21.1 | — | — |
| 2024-09 | 103 | 33 | 38.8 | 34 | — | — | — |
| 2024-10 | 102 | 37.3 | 44.1 | — | — | — | — |
| 2024-11 | 166 | 50.6 | — | — | — | — | — |
| 2024-12 | 165 | — | — | — | — | — | — |

> Пустые клетки — месяцы, которые для когорты ещё не наступили. Данные заканчиваются 31.12.2024.

### Что видно

- Через месяц возвращается **от 26 до 51%** клиентов, чаще всего около трети.
- **Удержание читается по диагоналям.** Ноябрь и декабрь поднимают все когорты сразу: у октябрьской когорты 2-й месяц (декабрь) выше 1-го (44,1% против 37,3%), у июльской 5-й месяц (декабрь) — максимум строки, 32,4%. Это сезонность, а не улучшение продукта, и сравнивать когорты нужно с её поправкой.
- Ноябрьская и декабрьская когорты самые большие (166 и 165 клиентов): праздничный спрос приводит новых покупателей.

---

## 2. Удержание по каналам

```sql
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
```

### Как это работает

- Берём только когорты **до сентября включительно**: у них уже прошло 3 полных месяца, иначе свежие когорты занизили бы удержание в 3-м месяце.
- **`MAX(CASE …)` по клиенту** превращает его историю в два флага: вернулся ли в 1-й и в 3-й месяц.
- Сумма флагов, делённая на число клиентов, — это доля вернувшихся.

### Результат

| channel | customers | retention_m1_pct | retention_m3_pct |
|---|---:|---:|---:|
| referral | 150 | 50 | 28.7 |
| organic | 286 | 35 | 26.6 |
| ads | 151 | 23.2 | 19.9 |
| social | 166 | 25.3 | 16.9 |

### Что видно

- **Referral удерживает лучше всех**: через месяц возвращается половина клиентов, через три — 28,7%.
- **Ads и social** через месяц удерживают вдвое хуже referral (23–25%).
- Вывод для бюджета: стоимость привлечения через рекламу нужно сравнивать с выручкой клиента за весь срок жизни, а не с первой покупкой. Реферальная программа может окупаться лучше, даже если приводит меньше людей.

---

## 💡 Приёмы SQL в кейсе

| Приём | Зачем |
|---|---|
| `DATE_TRUNC` + разница в месяцах через `EXTRACT` | Номер месяца жизни когорты |
| `COUNT(*)` после `SELECT DISTINCT` | Уникальные активные клиенты |
| `MAX(...) FILTER (WHERE ...)` | Разворот строк в столбцы (pivot) |
| `MAX(CASE ...)` на уровне клиента | Флаги событий для каждого клиента |
| Отсечение незрелых когорт | Честное сравнение без перекоса |
