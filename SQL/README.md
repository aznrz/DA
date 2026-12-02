<div align="center">

# 🗄️ Customer & Transactions Analysis

**Клиенты и транзакции в MySQL: постоянные клиенты, средний чек, сегменты по полу и возрасту**

![MySQL](https://img.shields.io/badge/MySQL-4479A1?style=for-the-badge&logo=mysql&logoColor=white)
![CTE](https://img.shields.io/badge/CTE-555555?style=for-the-badge)
![Window Functions](https://img.shields.io/badge/Window%20Functions-555555?style=for-the-badge)

[⬅ Назад к портфолио](../README.md) · [📄 Весь скрипт одним файлом](Project%2008.08.2025.sql)

</div>

---

## 📌 О проекте

Есть две таблицы: клиенты и их покупки. Нужно ответить на пять вопросов о периоде **с 01.06.2015 по 31.05.2016**:

| # | Вопрос | Приёмы |
|:-:|---|---|
| 1 | [Кто покупал каждый месяц и сколько тратил?](#1-постоянные-клиенты-1212-месяцев) | CTE, `HAVING` |
| 2 | [Как менялись чек, операции и клиенты по месяцам?](#2-помесячная-динамика) | CTE, `CROSS JOIN` |
| 3 | [Какую долю операций и выручки дают M, F и клиенты без пола?](#3-доли-по-полу-в-каждом-месяце) | `NULLIF`, оконная `SUM() OVER` |
| 4 | [Сколько покупают возрастные группы?](#4-возрастные-группы-за-период) | `CASE`, группы по 10 лет |
| 5 | [Как распределяются возрастные группы по кварталам?](#5-возрастные-группы-по-кварталам) | `QUARTER`, оконные доли |

---

## ⚙️ Данные

```mermaid
erDiagram
    customers ||--o{ transactions : "Id_client = ID_client"
    customers {
        INT Id_client PK
        FLOAT Total_amount
        ENUM Gender "M / F"
        INT Age
        INT Count_city
        INT Response_communcation
        INT Communication_3month
        INT Tenure
    }
    transactions {
        DATE date_new
        INT Id_check
        INT ID_client FK
        DECIMAL Count_products
        DECIMAL Sum_payment
    }
```

> [!NOTE]
> Одна строка в `transactions` — это **позиция чека**, а не чек целиком. В одном чеке (`Id_check`) может быть несколько строк. Поэтому во всех запросах операции считаются как `COUNT(DISTINCT Id_check)`, а средний чек — по суммам чеков, а не по строкам.

<details>
<summary><b>Создание базы и таблиц</b></summary>

```sql
CREATE DATABASE PROJECT;

CREATE TABLE customers (
    Id_client             INT PRIMARY KEY AUTO_INCREMENT,
    Total_amount          FLOAT,
    Gender                ENUM('M', 'F'),
    Age                   INT,
    Count_city            INT,
    Response_communcation INT,
    Communication_3month  INT,
    Tenure                INT
);

CREATE TABLE transactions (
    date_new       DATE,
    Id_check       INT,
    ID_client      INT,
    Count_products DECIMAL,
    Sum_payment    DECIMAL
);
```

Данные загружены через **Table Data Import Wizard** в MySQL Workbench.
</details>

### Период анализа

Во всех запросах период задаётся двумя переменными. Правая граница **не включается**, поэтому 1 июня 2016 года в выборку не попадает:

```sql
SET @start_dt = DATE('2015-06-01');
SET @end_dt   = DATE('2016-06-01');
-- WHERE date_new >= @start_dt AND date_new < @end_dt
```

Так период меняется в одном месте, а условие `<` не путается с последним днём месяца.

---

## 1. Постоянные клиенты: 12/12 месяцев

**Задача.** Найти клиентов, которые покупали **каждый месяц** периода, и для каждого посчитать средний чек, среднюю сумму покупок в месяц и общее число операций.

**Логика по шагам:**

```
tx ─┬─→ check_totals ──→ avg_check     (средний чек клиента)
    └─→ client_month ─┬→ continuous    (12 разных месяцев)
                      └→ client_year   (итоги за год)
                              ↓
                  continuous ⋈ client_year ⋈ avg_check
```

```sql
WITH
tx AS (                  -- транзакции периода + первый день месяца
  SELECT ID_client, Id_check,
         DATE_FORMAT(date_new, '%Y-%m-01') AS month_start,
         Sum_payment
  FROM transactions
  WHERE date_new >= @start_dt AND date_new < @end_dt
),
check_totals AS (        -- сумма каждого чека
  SELECT ID_client, Id_check, SUM(Sum_payment) AS check_amount
  FROM tx
  GROUP BY ID_client, Id_check
),
client_month AS (        -- активность клиента по месяцам
  SELECT ID_client, month_start,
         COUNT(DISTINCT Id_check) AS ops_in_month,
         SUM(Sum_payment)         AS revenue_in_month
  FROM tx
  GROUP BY ID_client, month_start
),
continuous AS (          -- клиенты, покупавшие все 12 месяцев
  SELECT ID_client
  FROM client_month
  GROUP BY ID_client
  HAVING COUNT(DISTINCT month_start) = 12
),
client_year AS (         -- итоги клиента за период
  SELECT ID_client,
         SUM(ops_in_month)     AS ops_cnt_period,
         SUM(revenue_in_month) AS revenue_period
  FROM client_month
  GROUP BY ID_client
),
avg_check AS (           -- средний чек клиента
  SELECT ID_client, AVG(check_amount) AS avg_check_period
  FROM check_totals
  GROUP BY ID_client
)
SELECT c.ID_client                     AS client_id,
       ROUND(a.avg_check_period, 2)    AS avg_check_period,
       ROUND(y.revenue_period / 12, 2) AS avg_month_purchase,
       y.ops_cnt_period                AS ops_cnt_period
FROM continuous c
JOIN client_year y USING (ID_client)
JOIN avg_check   a USING (ID_client)
ORDER BY client_id;
```

**Почему так:**
- `DATE_FORMAT(..., '%Y-%m-01')` приводит любую дату к первому числу месяца, чтобы группировать по месяцам.
- `HAVING COUNT(DISTINCT month_start) = 12` оставляет только тех, у кого есть покупки в каждом из 12 месяцев.
- Средняя сумма в месяц делится ровно на 12: для постоянного клиента все месяцы активны.

| Результат | Смысл |
|---|---|
| `avg_check_period` | Средняя сумма одного чека клиента |
| `avg_month_purchase` | Сколько клиент в среднем тратит за месяц |
| `ops_cnt_period` | Сколько чеков за год |

---

## 2. Помесячная динамика

**Задача.** Для каждого месяца посчитать средний чек, число операций и клиентов, а также долю месяца в годовых операциях и выручке.

```sql
WITH
tx AS (
  SELECT ID_client, Id_check,
         DATE_FORMAT(date_new, '%Y-%m-01') AS month_start,
         Sum_payment
  FROM transactions
  WHERE date_new >= @start_dt AND date_new < @end_dt
),
check_totals AS (        -- позиции собираем в чек
  SELECT ID_client, Id_check,
         MIN(month_start) AS month_start,
         SUM(Sum_payment) AS check_amount
  FROM tx
  GROUP BY ID_client, Id_check
),
month_totals AS (        -- итоги месяца
  SELECT month_start,
         COUNT(DISTINCT Id_check)  AS ops_in_month,
         COUNT(DISTINCT ID_client) AS clients_in_month,
         SUM(Sum_payment)          AS revenue_in_month
  FROM tx
  GROUP BY month_start
),
avg_check_by_month AS (  -- средний чек месяца
  SELECT month_start, AVG(check_amount) AS avg_check
  FROM check_totals
  GROUP BY month_start
),
year_totals AS (         -- итоги всего периода (одна строка)
  SELECT COUNT(DISTINCT Id_check) AS year_ops,
         SUM(Sum_payment)         AS year_revenue
  FROM tx
)
SELECT m.month_start                                        AS month,
       ROUND(a.avg_check, 2)                                AS avg_check_in_month,
       m.ops_in_month,
       m.clients_in_month,
       ROUND(m.ops_in_month     / yt.year_ops     * 100, 2) AS ops_share_of_year_pct,
       ROUND(m.revenue_in_month / yt.year_revenue * 100, 2) AS revenue_share_of_year_pct
FROM month_totals m
JOIN avg_check_by_month a USING (month_start)
CROSS JOIN year_totals yt
ORDER BY month;
```

**Почему так:**
- `MIN(month_start)` в `check_totals` привязывает чек к одному месяцу, даже если позиции чека попали в разные строки.
- `year_totals` возвращает одну строку, поэтому `CROSS JOIN` просто добавляет годовые итоги к каждому месяцу, и долю можно посчитать прямо в `SELECT`.

---

## 3. Доли по полу в каждом месяце

**Задача.** Какую долю операций и выручки в каждом месяце дают мужчины, женщины и клиенты без указанного пола.

```sql
WITH
tx AS (
  SELECT t.ID_client, t.Id_check,
         DATE_FORMAT(t.date_new, '%Y-%m-01') AS month_start,
         t.Sum_payment
  FROM transactions t
  WHERE t.date_new >= @start_dt AND t.date_new < @end_dt
),
gender_map AS (          -- пусто или NULL → 'NA'
  SELECT c.Id_client,
         COALESCE(NULLIF(TRIM(c.Gender), ''), 'NA') AS Gender
  FROM customers c
),
g_month AS (             -- операции и выручка по месяцу и полу
  SELECT x.month_start, gm.Gender,
         COUNT(DISTINCT x.Id_check) AS ops,
         SUM(x.Sum_payment)         AS revenue
  FROM tx x
  LEFT JOIN gender_map gm ON gm.Id_client = x.ID_client
  GROUP BY x.month_start, gm.Gender
)
SELECT month_start, Gender, ops, revenue,
       ROUND(ops     / SUM(ops)     OVER (PARTITION BY month_start) * 100, 2) AS ops_share_in_month_pct,
       ROUND(revenue / SUM(revenue) OVER (PARTITION BY month_start) * 100, 2) AS revenue_share_in_month_pct
FROM g_month
ORDER BY month_start, Gender;
```

**Почему так:**
- `COALESCE(NULLIF(TRIM(Gender), ''), 'NA')` сводит `NULL`, пустую строку и пробелы к одному значению `NA`, чтобы такие клиенты не потерялись.
- `LEFT JOIN` сохраняет транзакции, даже если клиента нет в справочнике.
- `SUM(...) OVER (PARTITION BY month_start)` считает итог месяца, не схлопывая строки. Поэтому доли M, F и NA внутри каждого месяца в сумме дают 100%.

---

## 4. Возрастные группы за период

**Задача.** Сколько операций и на какую сумму сделали клиенты разных возрастов за весь период.

```sql
WITH
tx AS (
  SELECT ID_client, Id_check, Sum_payment
  FROM transactions
  WHERE date_new >= @start_dt AND date_new < @end_dt
),
age_map AS (             -- группы по 10 лет, NULL → 'NA'
  SELECT c.Id_client,
         CASE
           WHEN c.Age IS NULL THEN 'NA'
           ELSE CONCAT(FLOOR(c.Age/10)*10, '-', FLOOR(c.Age/10)*10 + 9)
         END AS age_band
  FROM customers c
),
agg_age AS (
  SELECT COALESCE(am.age_band, 'NA') AS age_band,
         COUNT(DISTINCT t.Id_check)  AS ops_cnt_period,
         SUM(t.Sum_payment)          AS sum_period
  FROM tx t
  LEFT JOIN age_map am ON am.Id_client = t.ID_client
  GROUP BY COALESCE(am.age_band, 'NA')
)
SELECT *
FROM agg_age
ORDER BY
  CASE WHEN age_band = 'NA' THEN 999
       ELSE CAST(SUBSTRING_INDEX(age_band, '-', 1) AS UNSIGNED) END;
```

**Почему так:**
- `FLOOR(Age/10)*10` округляет возраст вниз до десятка: 37 → `30-39`.
- Сортировка по тексту поставила бы `100-109` перед `20-29`. Поэтому из названия группы берётся первое число (`SUBSTRING_INDEX`) и сортировка идёт по нему, а `NA` уходит в конец через значение 999.

---

## 5. Возрастные группы по кварталам

**Задача.** Для каждого квартала и возрастной группы посчитать операции, выручку, средний чек и долю группы внутри квартала.

```sql
WITH
tx AS (
  SELECT ID_client, Id_check, date_new, Sum_payment
  FROM transactions
  WHERE date_new >= @start_dt AND date_new < @end_dt
),
check_totals AS (        -- чеки с датой и суммой
  SELECT ID_client, Id_check,
         MIN(date_new)    AS check_date,
         SUM(Sum_payment) AS check_amount
  FROM tx
  GROUP BY ID_client, Id_check
),
age_map AS (
  SELECT c.Id_client,
         CASE
           WHEN c.Age IS NULL THEN 'NA'
           ELSE CONCAT(FLOOR(c.Age/10)*10, '-', FLOOR(c.Age/10)*10 + 9)
         END AS age_band
  FROM customers c
),
checks_age_q AS (        -- чек + возрастная группа + квартал
  SELECT ct.Id_check,
         COALESCE(am.age_band, 'NA')                               AS age_band,
         CONCAT(YEAR(ct.check_date), '-Q', QUARTER(ct.check_date)) AS yq,
         ct.check_amount
  FROM check_totals ct
  LEFT JOIN age_map am ON am.Id_client = ct.ID_client
),
agg_q AS (
  SELECT yq, age_band,
         COUNT(*)          AS ops,
         SUM(check_amount) AS revenue,
         AVG(check_amount) AS avg_check
  FROM checks_age_q
  GROUP BY yq, age_band
)
SELECT yq, age_band, ops, revenue,
       ROUND(avg_check, 2) AS avg_check,
       ROUND(ops     / SUM(ops)     OVER (PARTITION BY yq) * 100, 2) AS ops_share_pct_quarter,
       ROUND(revenue / SUM(revenue) OVER (PARTITION BY yq) * 100, 2) AS revenue_share_pct_quarter
FROM agg_q
ORDER BY yq,
  CASE WHEN age_band = 'NA' THEN 999
       ELSE CAST(SUBSTRING_INDEX(age_band, '-', 1) AS UNSIGNED) END;
```

**Почему так:**
- Здесь сначала собираются чеки, поэтому `COUNT(*)` в `agg_q` — это уже число чеков, а `AVG(check_amount)` — настоящий средний чек.
- Квартал записывается как `2015-Q3`: такие подписи правильно сортируются как текст.
- Доли считаются оконной функцией внутри квартала, как в запросе 3.

---

## 💡 Что показывает проект

| Приём | Где |
|---|---|
| Цепочки CTE: каждый шаг отвечает за одно действие | Все запросы |
| Сбор позиций в чек перед расчётом среднего | 1, 2, 5 |
| Фильтр групп через `HAVING` | 1 |
| Оконные функции для долей без подзапросов | 3, 5 |
| Обработка пустых значений (`NULLIF`, `COALESCE`, `LEFT JOIN`) | 3, 4, 5 |
| Числовая сортировка текстовых групп | 4, 5 |
| Период в переменных с открытой правой границей | Все запросы |
