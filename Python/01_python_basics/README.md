<div align="center">

# 🐍 Основы Python для аналитика

**От сырой выгрузки до отчёта на чистом Python, плюс сбор данных через REST API**

![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![requests](https://img.shields.io/badge/requests-REST%20API-555555?style=for-the-badge)

[⬅ Все Python-проекты](../README.md)

</div>

---

## 📓 [python_basics_for_analyst.ipynb](python_basics_for_analyst.ipynb)

Из учётной системы пришла «грязная» выгрузка [orders_raw.csv](data/orders_raw.csv): пробелы в именах, города в разном регистре (`almaty`, `ALMATY`), сумма с пробелом внутри (`8 400`), пустые и нечисловые суммы (`abc`). Нужно очистить её и посчитать выручку по городам, лучших клиентов и средний чек.

| Шаг | Конструкции Python |
|---|---|
| Чтение файла, который может отсутствовать | `with open`, `try / except FileNotFoundError` |
| Очистка значений | Функции, строковые методы, `float()` в `try / except ValueError` |
| Отбор плохих строк на проверку | Циклы, условия, распаковка кортежей |
| Уникальные города | Множества и set comprehension |
| Выручка по городам | Словари, `dict.get`, сортировка с `lambda` |
| Клиент и его заказы | Класс с методами `total()`, `avg_check()`, `is_vip()` |
| Фильтр клиентов | Функция с параметрами по умолчанию |
| Запись отчёта | Запись в файл, f-строки с форматированием |
| То же в pandas | Переиспользование своих функций через `.map` |

**Результат:** 14 из 15 строк очищены, одна отложена на проверку; 7 написаний городов свелись к 4; Алматы даёт 74% выручки.

---

## 🌐 [hh_api_collector.py](hh_api_collector.py)

Скрипт собирает вакансии с [HeadHunter API](https://api.hh.ru/) в CSV. Это источник данных для дашборда [HeadHunter Analytics](../../PowerBI/HeadHunterAnalytics/).

- Постраничная загрузка (до 20 страниц по 100 вакансий) с паузой между запросами
- Обработка ошибок сети и конца выдачи
- Разворачивание вложенного JSON (зарплата, работодатель, город, опыт) в плоскую таблицу
- Удаление дублей, когда вакансия находится по нескольким запросам

```bash
pip install requests pandas
python hh_api_collector.py                      # «Аналитик данных», «Data Analyst», «BI аналитик» по Казахстану
python hh_api_collector.py "BI Developer" 160   # свой запрос, регион 160 = Алматы
```
