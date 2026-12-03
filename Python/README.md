<div align="center">

# 🐍 Python для анализа данных

**Ноутбуки с полным циклом: вопрос бизнеса → данные → анализ → графики → выводы**

![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![pandas](https://img.shields.io/badge/pandas-150458?style=for-the-badge&logo=pandas&logoColor=white)
![NumPy](https://img.shields.io/badge/NumPy-013243?style=for-the-badge&logo=numpy&logoColor=white)
![SciPy](https://img.shields.io/badge/SciPy-8CAAE6?style=for-the-badge&logo=scipy&logoColor=white)
![Matplotlib](https://img.shields.io/badge/Matplotlib-11557C?style=for-the-badge)
![Jupyter](https://img.shields.io/badge/Jupyter-F37626?style=for-the-badge&logo=jupyter&logoColor=white)

[⬅ Назад к портфолио](../README.md)

</div>

---

## 🗂 Проекты

| # | Проект | Вопрос | Инструменты |
|:-:|---|---|---|
| 01 | [**Основы Python для аналитика**](01_python_basics/) | Очистить «грязную» выгрузку заказов и собрать отчёт без pandas; сбор вакансий через HH API | Коллекции, функции, исключения, файлы, классы, `requests` |
| 02 | [**Авиаперелёты США 2008**](02_eda_flights/) | Почему отменяют рейсы, когда копятся задержки, какая сезонность — на 7 млн строк | pandas, оптимизация памяти, matplotlib, seaborn |
| 03 | [**Продажи Walmart**](03_eda_walmart/) | Что движет продажами 45 магазинов: сезон, праздники, магазины или экономика | pandas, временные ряды, Pareto, корреляции |
| 04 | [**Статистика и A/B-тесты**](04_statistics/) | Различаются ли продукты, какой тест выбрать, каков эффект программы лояльности | scipy.stats, statsmodels, t-тесты, Mann-Whitney, KS, DiD |
| 05 | [**Продуктовые метрики**](05_product_metrics/) | Активность, отток, CLV по каналам, сегменты клиентов | pandas, scikit-learn (KMeans) |

<p align="center">
  <img src="02_eda_flights/images/hourly.png" alt="Вылеты и задержки по часам" width="49%">
  <img src="03_eda_walmart/images/weekly_sales.png" alt="Продажи Walmart по неделям" width="49%">
</p>

---

## 💡 Что показывают ноутбуки

| Навык | Где |
|---|---|
| Очистка данных: пробелы, регистр, нечисловые значения, пропуски | 01, 03 |
| Работа с большими файлами: выбор колонок, компактные типы, `category` | 02 |
| Группировки, сводные таблицы, временные ряды, скользящие средние | 02, 03, 05 |
| Описательная статистика, выбросы, нормальность, z-оценки | 04 |
| Проверка гипотез и выбор теста под вопрос | 04 |
| Причинный эффект: Difference-in-Differences с регрессией | 04 |
| Retention, churn, CLV, кластеризация клиентов | 05 |
| Работа с REST API и вложенным JSON | 01 |

Каждый ноутбук заканчивается таблицей выводов: что нашли и что с этим делать.

---

## 🚀 Как запустить

```bash
pip install -r requirements.txt
jupyter notebook
```

Все результаты и графики уже сохранены в ноутбуках, GitHub показывает их без запуска. Данные лежат в папках `data/` у каждого проекта. Исключение — файл авиаперелётов, он слишком большой для GitHub (см. [02_eda_flights](02_eda_flights/)).
