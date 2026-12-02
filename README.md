<div align="center">

# 📊 Портфолио по аналитике данных

**Power BI · SQL · Python · Apache Airflow · JavaScript · локальные LLM**

[![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)](PowerBI/)
[![Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)](Airflow/)
[![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)](#-стек-технологий)
[![SQL](https://img.shields.io/badge/SQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)](SQL/)
[![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)](Airflow/ETL_Airflow_Project/)
[![JavaScript](https://img.shields.io/badge/JavaScript-F7DF1E?style=for-the-badge&logo=javascript&logoColor=black)](Web/Quiz/)
[![Ollama](https://img.shields.io/badge/Ollama-000000?style=for-the-badge&logo=ollama&logoColor=white)](AI/TelegramBOT_7B_Q4/)

Проекты с полным циклом работы с данными: сбор → очистка → хранилище → модель → дашборд → выводы.

[Проекты](#-проекты) · [Power BI](#-power-bi) · [Data Engineering](#%EF%B8%8F-data-engineering) · [SQL](#%EF%B8%8F-sql) · [Web](#-web) · [AI](#-ai) · [Стек](#-стек-технологий) · [Контакты](#-контакты)

</div>

---

## 🗂 Проекты

| | Проект | О чём | Инструменты |
|:-:|---|---|---|
| 📊 | [**HeadHunter Analytics**](PowerBI/HeadHunterAnalytics/) | Рынок вакансий аналитиков: спрос, зарплаты, навыки | Power BI · Python · HH API |
| 👥 | [**HR Analytics**](PowerBI/HR_Analytics/) | Текучесть персонала и группы риска | Power BI · DAX · Power Query |
| 🎯 | [**Managers Sales Plan**](PowerBI/ManagersSalesPlan/) | KPI менеджеров: факт против плана | Power BI · SQL · Power Automate |
| ⚙️ | [**ETL Airflow Project**](Airflow/ETL_Airflow_Project/) | Пайплайн CSV + Excel → PostgreSQL → звёздная схема | Airflow · Python · SQL · Docker |
| 🗄️ | [**Customer & Transactions SQL**](SQL/) | Средний чек, сегменты по полу и возрасту, динамика | MySQL · CTE · оконные функции |
| 🍥 | [**Quiz PWA**](Web/Quiz/) | Адаптивный квиз: интервальные повторения, оценка готовности, рекомендации | JavaScript · Firebase · Cloudflare Workers |
| 🤖 | [**AI Mentor Bot**](AI/TelegramBOT_7B_Q4/) | Локальный ИИ-помощник аналитика в Telegram | Python · Ollama · Mistral 7B |

---

## 📊 Power BI

### HeadHunter Analytics

> Дашборд рынка вакансий для аналитиков данных по данным HeadHunter API.

<img src="PowerBI/HeadHunterAnalytics/images/HR%20Analytics%20main%20page.png" alt="HeadHunter Analytics — главная страница" width="100%">

- ETL на Python: сбор через API → фильтр по стоп-словам → инкрементальная загрузка
- Зарплаты, навыки, география и динамика вакансий
- Звёздная схема: `FactVacancies` + `DimDate`, `DimCompany`, `DimLocation`

| Показатель | Значение |
|---|---|
| Топ-навыки | Excel — 46%, SQL — 36% вакансий |
| Главный город по спросу | Алматы — 63% |
| Зарплата при опыте 6+ лет | ~700 000 KZT |
| Самые дорогие навыки | A/B testing, Airflow, ETL |

**[→ Подробнее о проекте](PowerBI/HeadHunterAnalytics/)**

---

### HR Analytics

> Дашборд текучести персонала и HR-метрик.

<img src="PowerBI/HR_Analytics/image/Main%20Page.png" alt="HR Analytics — главная страница" width="100%">

- Метрики: % текучести, средний возраст, зарплата и стаж
- Разрезы по возрасту, должности, образованию и уровню зарплат
- Выводы: чаще всего уходят сотрудники в первые годы работы; самая мобильная группа — 26–35 лет; чем выше удовлетворённость, тем лучше удержание

**[→ Подробнее о проекте](PowerBI/HR_Analytics/)**

---

### Managers Sales Plan

> KPI-дашборд эффективности менеджеров по продажам.

- Факт против плана в разрезе менеджеров, регионов и партнёров
- Источники: PostgreSQL, SharePoint, Excel
- Обновление данных автоматизировано через Power Automate

**[→ Подробнее о проекте](PowerBI/ManagersSalesPlan/)** · [📄 PDF-версия отчёта](PowerBI/ManagersSalesPlan/Managers%20Sales%20Plan%202025.pdf)

---

## ⚙️ Data Engineering

### ETL Airflow Project

> ETL-пайплайн в Docker: продажи Superstore из CSV и Excel проходят через Apache Airflow в PostgreSQL по слоям raw → staging → mart, а звёздная схема уходит в Power BI.

```
CSV   ─┐
       ├─→  Airflow (Python + SQL)  →  PostgreSQL: raw → staging → mart  →  Power BI
Excel ─┘
```

<img src="Airflow/ETL_Airflow_Project/docs/dag_graph.png" alt="Граф DAG в Airflow" width="100%">

- DAG из 15 задач: две параллельные ветки загрузки, проверки качества, staging и mart
- 15 проверок качества (схема `dq`): если проверка не прошла, staging и mart остаются прежними
- Загрузка в транзакциях, повторный запуск не задваивает данные, количество строк сверяется на каждом шаге
- Звёздная схема: `fact_sales` + `dim_customer`, `dim_product`, `dim_location`, `dim_date`

**[→ Подробнее о проекте](Airflow/ETL_Airflow_Project/)**

---

## 🗄️ SQL

### Customer & Transactions Analysis

> Анализ клиентов и транзакций в MySQL: от создания таблиц до помесячной и поквартальной аналитики.

- Постоянные клиенты, которые покупали все 12 месяцев: средний чек и траты в месяц
- Помесячно: число операций, уникальные клиенты, выручка, доля месяца от года
- Доли операций и выручки по полу (M / F / NA) через оконные функции
- Возрастные группы с шагом 10 лет, поквартальная динамика
- Средний чек считается по чекам, а не по строкам: позиции сначала собираются в чек

**[→ Разбор всех запросов с кодом и объяснениями](SQL/)**

---

## 🍥 Web

### Quiz PWA

> Устанавливаемое веб-приложение для квизов по 7 вселенным (240 вопросов). Внутри работает движок адаптивного обучения, и всё это держится на бесплатных тарифах.

<img src="Web/Quiz/docs/screenshots/01-home.png" alt="Quiz — главный экран" width="100%">

- Интервальные повторения по системе Лейтнера: вопрос переходит между 5 уровнями в зависимости от ответов
- Оценка готовности 0–100 с 95% доверительным интервалом (bootstrap) и поиск слабых тем
- Рекомендации следующего шага и план занятий
- Без фреймворков: чистый JavaScript, Chart.js, офлайн-режим через Service Worker
- Безопасность на стороне сервера: правила Firestore, ограничение запросов в Cloudflare Worker
- E2E-тесты на Playwright

🔗 **[Демо](https://naruto.ms-cert.workers.dev)** · **[→ Подробнее о проекте](Web/Quiz/)**

---

## 🤖 AI

### AI Mentor Bot

> Локальный ИИ-ассистент для аналитиков в Telegram. Модель работает на вашем компьютере, данные не уходят в облако.

- Помогает с Python (Pandas, NumPy), SQL и формулами Excel
- Помнит контекст диалога, команда `/clear` его сбрасывает
- Отвечает коротко: только суть и готовый код

| Квантование | RAM | Когда выбирать |
|---|---|---|
| Q3 | < 8 ГБ | Слабый компьютер |
| **Q4** | **8–10 ГБ** | **Оптимально, по умолчанию** |
| Q8 | 12–16 ГБ | Максимальная точность |

**[→ Подробнее о проекте](AI/TelegramBOT_7B_Q4/)**

---

## 🛠 Стек технологий

| Область | Инструменты |
|---|---|
| BI и визуализация | Power BI, DAX, Power Query (M) |
| Языки | Python, SQL, JavaScript |
| Хранилища | PostgreSQL, MySQL |
| ETL и автоматизация | Apache Airflow, Docker, Power Automate, REST API |
| Веб и облако | Firebase (Auth, Firestore), Cloudflare Workers, PWA, Playwright |
| AI и LLM | Ollama, Mistral 7B, Telegram Bot API |
| Источники | Excel, CSV, SharePoint, HH API |
| Моделирование | Star Schema, слои raw / staging / mart, проверки качества данных |

---

## 📬 Контакты

[![GitHub](https://img.shields.io/badge/GitHub-aznrz-181717?style=for-the-badge&logo=github&logoColor=white)](https://github.com/aznrz)
