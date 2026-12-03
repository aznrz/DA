<div align="center">

# 📊 Портфолио по аналитике данных

**Power BI · SQL · Python · Apache Airflow · JavaScript · Azure AI · LLM**

[![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)](PowerBI/)
[![Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)](Airflow/)
[![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)](Python/)
[![SQL](https://img.shields.io/badge/SQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)](SQL/)
[![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)](Airflow/ETL_Airflow_Project/)
[![JavaScript](https://img.shields.io/badge/JavaScript-F7DF1E?style=for-the-badge&logo=javascript&logoColor=black)](Web/Quiz/)
[![Azure AI](https://img.shields.io/badge/Azure%20AI-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)](AI-Azure-Learning/)
[![Ollama](https://img.shields.io/badge/Ollama-000000?style=for-the-badge&logo=ollama&logoColor=white)](TelegramBot/)

Проекты с полным циклом работы с данными: сбор → очистка → хранилище → модель → дашборд → выводы.

[Проекты](#-проекты) · [Power BI](#-power-bi) · [Data Engineering](#%EF%B8%8F-data-engineering) · [SQL](#%EF%B8%8F-sql) · [Python](#-python) · [Web](#-web) · [AI](#-ai) · [Стек](#-стек-технологий) · [Контакты](#-контакты)

</div>

---

## 🗂 Проекты

| | Проект | О чём | Инструменты |
|:-:|---|---|---|
| 📊 | [**HeadHunter Analytics**](PowerBI/HeadHunterAnalytics/) | Рынок вакансий аналитиков: спрос, зарплаты, навыки | Power BI · Python · HH API |
| 👥 | [**HR Analytics**](PowerBI/HR_Analytics/) | Текучесть персонала и группы риска | Power BI · DAX · Power Query |
| 🎯 | [**Managers Sales Plan**](PowerBI/ManagersSalesPlan/) | KPI менеджеров: факт против плана | Power BI · SQL · Power Automate |
| ⚙️ | [**ETL Airflow Project**](Airflow/ETL_Airflow_Project/) | Пайплайн CSV + Excel → PostgreSQL → звёздная схема | Airflow · Python · SQL · Docker |
| 🗄️ | [**SQL-кейсы**](SQL/) | Когорты, RFM, воронки, оконные функции, gaps & islands | PostgreSQL · MySQL · CTE · оконные функции |
| 🐍 | [**Python-ноутбуки**](Python/) | EDA 7 млн авиарейсов и продаж Walmart, статистика и A/B, продуктовые метрики | pandas · SciPy · statsmodels · scikit-learn |
| 🍥 | [**Quiz PWA**](Web/Quiz/) | Адаптивный квиз: интервальные повторения, оценка готовности, рекомендации | JavaScript · Firebase · Cloudflare Workers |
| ☁️ | [**AI Azure Learning**](AI-Azure-Learning/) | Курс Azure AI: речь, зрение, NLP, GenAI + конвейер разбора отзывов | Azure AI Services · Azure OpenAI · Python |
| 🤖 | [**AI Mentor Bot**](TelegramBot/) | Локальный ИИ-помощник аналитика в Telegram | Python · Ollama · Mistral 7B |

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

> Шесть разборов аналитических задач. В каждом: бизнес-вопрос, код, объяснение логики, результат на данных и выводы.

| Кейс | Что решает |
|---|---|
| [Клиенты и транзакции](SQL/01_customer_transactions/) | Постоянные клиенты, средний чек, сегменты по полу и возрасту (MySQL) |
| [Когортный анализ](SQL/02_cohort_retention/) | Матрица удержания, удержание по каналам |
| [RFM-сегментация](SQL/03_rfm_segmentation/) | Сегменты клиентов и их вклад в выручку |
| [Воронка конверсии](SQL/04_funnel_conversion/) | Где теряются новички, время до первой покупки |
| [Оконные функции](SQL/05_window_functions/) | MoM, накопленный итог, скользящее среднее, топ-N в группе |
| [Gaps & islands](SQL/06_sessions_and_streaks/) | Сессии из сырых кликов, серии месяцев подряд |

CTE · оконные функции (`LAG`, `NTILE`, `DENSE_RANK`, рамки `ROWS`) · pivot через `FILTER` · перцентили · `generate_series`

**[→ Все SQL-кейсы](SQL/)**

---

## 🐍 Python

> Пять проектов в Jupyter: в каждом вопрос бизнеса, анализ, графики и таблица выводов.

<img src="Python/02_eda_flights/images/hourly.png" alt="Вылеты и задержки по часам" width="100%">

| Проект | Главный вывод |
|---|---|
| [Основы Python для аналитика](Python/01_python_basics/) | Очистка «грязной» выгрузки на чистом Python; сборщик вакансий через HH API |
| [Авиаперелёты США 2008](Python/02_eda_flights/) | 7 млн рейсов: отменяется 1,96%, утром рейсы пунктуальны, к вечеру задержки копятся |
| [Продажи Walmart](Python/03_eda_walmart/) | Black Friday даёт +41%; флаг Christmas стоит не на той неделе; макрофакторы почти не влияют |
| [Статистика и A/B-тесты](Python/04_statistics/) | Как выбрать тест под вопрос; эффект программы лояльности по DiD — +24 $ на магазин в месяц |
| [Продуктовые метрики](Python/05_product_metrics/) | Клиент из рекомендаций ценнее рекламного в 2,6 раза; 14% клиентов дают 31% выручки |

**[→ Все Python-проекты](Python/)**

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

### AI Azure Learning

> Практика по курсу Microsoft Azure AI Services: 5 недель по разным областям ИИ и финальный проект.

| Неделя | Область | Что сделано |
|:-:|---|---|
| 1 | Речь и перевод | Синтез речи по SSML, голосовой переводчик |
| 2 | Компьютерное зрение | Анализ изображений, OCR, разбор чеков (Form Recognizer) |
| 3 | Анализ текста | Тональность и opinion mining, медицинские сущности, фейковые отзывы |
| 4 | Генеративный ИИ | GPT-4o, DALL·E 3, автосборка презентаций `.pptx` |

**Финальный проект: Feedback Triage.** Конвейер для отелей и туроператоров: OCR скриншота отзыва → перевод → тональность по аспектам → сводка менеджеру с приоритетом ответа. Разбор одного отзыва занимает 20–40 секунд вместо 5–15 минут вручную.

**[→ Подробнее о проекте](AI-Azure-Learning/)**

---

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

**[→ Подробнее о проекте](TelegramBot/)**

---

## 🛠 Стек технологий

| Область | Инструменты |
|---|---|
| BI и визуализация | Power BI, DAX, Power Query (M) |
| Языки | Python (pandas, NumPy, SciPy, statsmodels, scikit-learn), SQL, JavaScript |
| Хранилища | PostgreSQL, MySQL |
| ETL и автоматизация | Apache Airflow, Docker, Power Automate, REST API |
| Веб и облако | Firebase (Auth, Firestore), Cloudflare Workers, PWA, Playwright |
| AI и LLM | Azure AI Services (Speech, Vision, Language), Azure OpenAI, Claude Code, Ollama, Mistral 7B, Telegram Bot API |
| Источники | Excel, CSV, SharePoint, HH API |
| Моделирование | Star Schema, слои raw / staging / mart, проверки качества данных |

---

## 📬 Контакты

[![GitHub](https://img.shields.io/badge/GitHub-aznrz-181717?style=for-the-badge&logo=github&logoColor=white)](https://github.com/aznrz)
