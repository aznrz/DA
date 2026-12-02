<div align="center">

# 🗄️ SQL-кейсы

**Разборы аналитических задач: код, результат на данных и выводы для бизнеса**

![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![MySQL](https://img.shields.io/badge/MySQL-4479A1?style=for-the-badge&logo=mysql&logoColor=white)
![CTE](https://img.shields.io/badge/CTE-555555?style=for-the-badge)
![Window Functions](https://img.shields.io/badge/Window%20Functions-555555?style=for-the-badge)

[⬅ Назад к портфолио](../README.md)

</div>

---

## 🗂 Кейсы

| # | Кейс | Бизнес-вопрос | Ключевые приёмы |
|:-:|---|---|---|
| 01 | [**Клиенты и транзакции**](01_customer_transactions/) | Постоянные клиенты, средний чек, сегменты по полу и возрасту | CTE, `HAVING`, оконные доли · MySQL |
| 02 | [**Когортный анализ удержания**](02_cohort_retention/) | Сколько клиентов возвращаются и какой канал удерживает лучше | `DATE_TRUNC`, pivot через `FILTER` |
| 03 | [**RFM-сегментация**](03_rfm_segmentation/) | На какие группы делятся клиенты и кого возвращать первым | `NTILE`, `CASE`, `SUM() OVER ()` |
| 04 | [**Воронка конверсии**](04_funnel_conversion/) | На каком шаге теряются новички и какой канал приводит покупателей | `VALUES`, `LAG`, `FIRST_VALUE`, перцентили |
| 05 | [**Оконные функции в продажах**](05_window_functions/) | MoM-рост, накопленный итог, скользящее среднее, топ-N, интервалы покупок | `LAG`, рамки `ROWS`, `DENSE_RANK`, `generate_series` |
| 06 | [**Сессии и серии (gaps & islands)**](06_sessions_and_streaks/) | Сессии из сырых кликов, месяцы подряд с покупками | Накопленная сумма флагов, `значение − ROW_NUMBER()` |

Каждый разбор устроен одинаково: **задача → код → как это работает → результат → что видно**.

---

## 🗃 Данные для кейсов 02–06

Общий набор данных интернет-магазина за 2024 год. Подробности и закономерности описаны в [data/](data/).

```mermaid
erDiagram
    users ||--o{ orders : "user_id"
    users ||--o{ events : "user_id"
    users {
        INT user_id PK
        DATE signup_date
        VARCHAR country "Kazakhstan / Uzbekistan / Kyrgyzstan"
        VARCHAR channel "organic / ads / social / referral"
    }
    orders {
        INT order_id PK
        INT user_id FK
        TIMESTAMP order_ts
        NUMERIC amount
        VARCHAR status "completed / cancelled / refunded"
    }
    events {
        INT user_id FK
        TIMESTAMP event_ts
        VARCHAR event_type "visit → view_product → add_to_cart → checkout → purchase"
    }
```

| Таблица | Строк |
|---|---:|
| `users` | 2 000 |
| `orders` | 3 453 |
| `events` | 49 853 |

> [!NOTE]
> Данные **синтетические**: их генерирует скрипт [generate_data.py](data/generate_data.py) с фиксированным seed. Закономерности в них заложены специально, чтобы запросам было что найти: разное удержание каналов, сезонность, отток на шагах воронки.

---

## 🚀 Как запустить

```bash
cd SQL/data
createdb shop
psql -d shop -f schema.sql             # создаёт таблицы и загружает CSV

psql -d shop -f ../02_cohort_retention/query.sql
```

Запросы написаны на **PostgreSQL**. Результаты в разборах получены прогоном этих же запросов.

Кейс 01 написан на **MySQL** и использует свои таблицы `customers` и `transactions`, их структура описана в [разборе](01_customer_transactions/).
