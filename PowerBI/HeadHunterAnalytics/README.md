<div align="center">

# 📊 HeadHunter Analytics

**Рынок вакансий аналитиков данных: спрос, зарплаты, навыки и география**

![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![REST API](https://img.shields.io/badge/HH%20API-D6001C?style=for-the-badge&logo=headhunter&logoColor=white)
![DAX](https://img.shields.io/badge/DAX-Star%20Schema-555555?style=for-the-badge)

📅 Создан 18.03.2026 · 🔄 Обновлён 23.03.2026 · 👤 Назаров А.

[⬅ Назад к портфолио](../../README.md)

</div>

---

<img src="images/HR%20Analytics%20main%20page.png" alt="Главная страница дашборда" width="100%">

## 📌 О проекте

Дашборд собирает вакансии аналитиков с HeadHunter API и показывает:

- как меняется спрос во времени;
- какие зарплаты предлагают и как они зависят от опыта;
- в каких городах и ролях больше всего вакансий;
- **какие навыки работодатели просят чаще всего и за какие платят больше.**

## 🛠 Стек

| Компонент | Инструмент |
|---|---|
| Сбор данных | Python, HeadHunter REST API |
| Справочник стоп-слов | Excel |
| Модель и расчёты | Power BI, DAX |

## 🐍 Пайплайн данных

```
HH API → Python: фильтр по стоп-словам → инкрементальная загрузка → история вакансий → Power BI
```

- Нерелевантные вакансии отсекаются по справочнику стоп-слов
- Новые вакансии догружаются к накопленной истории
- Каждой вакансии присваивается статус: **Активна** или **В архиве**

## ⚙️ Модель данных

Звёздная схема:

| Таблица | Что внутри |
|---|---|
| `FactVacancies` | Факты по вакансиям |
| `DimDate` | Календарь |
| `DimCompany` | Компании |
| `DimLocation` | Города |

<img src="images/Model%20View.png" alt="Модель данных" width="100%">

## 📏 Метрики

Количество вакансий · Средняя и медианная зарплата (KZT) · Количество компаний · Доля вакансий с указанной зарплатой · Динамика по датам · Частота упоминания навыков

Фильтры: город, опыт, роль, компания.

## 🧠 Анализ навыков

<img src="images/By%20skills.png" alt="Анализ навыков" width="100%">

| Навык | Доля вакансий |
|---|---:|
| Excel | 46% |
| SQL | 36% |
| 1C | 21% |
| Power BI | 16% |
| Python | 15% |
| API | 15% |

Также встречаются: UML, BPMN, REST API, Agile / Scrum, Tableau, DWH, ETL/ELT, PostgreSQL, MSSQL.

<details>
<summary>Подсказка по навыкам (tooltip)</summary>
<br>
<img src="images/By%20skills%20tooltip.png" alt="Подсказка по навыкам" width="100%">
</details>

## 💰 Зарплата по опыту

| Опыт | Зарплата, KZT |
|---|---:|
| Без опыта | ~280 000 |
| 1–3 года | ~430 000 |
| 3–6 лет | ~600 000 |
| 6+ лет | ~700 000 |

## 🔍 Выводы

- **Excel и SQL** — обязательный минимум для аналитика.
- Power BI и Tableau востребованы, Python и API нужны в более продвинутых ролях.
- Спрос на UML и BPMN показывает пересечение с системной аналитикой.
- Спрос сосредоточен в **Алматы (~63%)** и **Астане (~25%)**.
- Рынок ищет специалистов среднего уровня: **опыт 1–6 лет — около 89%** вакансий.
- BI-аналитикам предлагают более высокие зарплаты.
- Число вакансий растёт, но во многих не указана зарплата.
- **A/B testing, Airflow и ETL** дают самую высокую медианную зарплату. Навыки работы с пайплайнами и экспериментами заметно повышают стоимость специалиста.

## 🧮 DAX

<details>
<summary><b>Salary Row (KZT)</b> — зарплата вакансии в тенге</summary>

```DAX
Salary Row (KZT) =
VAR FromVal = 'final_df'[Зарплата От]
VAR ToVal   = 'final_df'[Зарплата До]
VAR Rate    = COALESCE('final_df'[Rate_Column], 1)
VAR RowSalary =
    IF(
        NOT ISBLANK(FromVal) && NOT ISBLANK(ToVal),
        (FromVal + ToVal) / 2,
        COALESCE(FromVal, ToVal)
    )
RETURN RowSalary * Rate
```
</details>

<details>
<summary><b>Средняя и медианная зарплата</b></summary>

```DAX
Зарплата средняя (KZT) =
AVERAGE('final_df'[Salary Row (KZT)])

Зарплата Медиана (KZT) =
MEDIAN('final_df'[Salary Row (KZT)])
```
</details>

## 📂 Файлы

| Путь | Что внутри |
|---|---|
| [powerbi/](powerbi/) | Файл отчёта `.pbix` |
| [scripts/](scripts/) | Python-скрипты сбора и загрузки |
| [data/](data/) | Данные |
| [images/](images/) | Скриншоты и описание дашборда |
| [requirements.txt](requirements.txt) | Зависимости Python |
