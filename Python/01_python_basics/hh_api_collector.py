"""Сбор вакансий с HeadHunter API в CSV.

Пример работы с REST API на Python: запросы с параметрами, постраничная загрузка,
обработка ошибок, пауза между запросами и разворачивание вложенного JSON в таблицу.
Этот сборщик — источник данных для дашборда PowerBI/HeadHunterAnalytics.

Запуск:
    pip install requests pandas
    python hh_api_collector.py                       # аналитики по Казахстану
    python hh_api_collector.py "BI Developer" 160    # свой запрос и регион
"""

import sys
import time

import pandas as pd
import requests

API_URL = "https://api.hh.ru/vacancies"
HEADERS = {"User-Agent": "portfolio-hh-collector/1.0"}  # HH требует User-Agent
MAX_PAGES = 20   # API отдаёт не больше 2000 вакансий: 20 страниц по 100
REGIONS = {"40": "Казахстан", "160": "Алматы", "159": "Астана", "113": "Россия"}


def fetch_vacancies(query: str, area: str = "40", per_page: int = 100) -> list[dict]:
    """Загружает все страницы выдачи по запросу. Ищет только в названии вакансии."""
    items = []
    for page in range(MAX_PAGES):
        params = {"text": query, "area": area, "per_page": per_page,
                  "page": page, "search_field": "name"}
        try:
            response = requests.get(API_URL, params=params, headers=HEADERS, timeout=15)
            if response.status_code == 400:      # страницы закончились
                break
            response.raise_for_status()
        except requests.RequestException as error:
            print(f"Ошибка на странице {page}: {error}")
            break

        batch = response.json().get("items", [])
        if not batch:
            break
        items.extend(batch)
        print(f"  страница {page}: +{len(batch)}")
        time.sleep(0.2)                          # не перегружаем API
    return items


def to_table(items: list[dict]) -> pd.DataFrame:
    """Разворачивает вложенные поля (зарплата, работодатель, город, опыт) в колонки."""
    def get(obj, *keys):
        for key in keys:
            if not isinstance(obj, dict):
                return None
            obj = obj.get(key)
        return obj

    rows = [{
        "id": v.get("id"),
        "name": v.get("name"),
        "employer": get(v, "employer", "name"),
        "city": get(v, "area", "name"),
        "experience": get(v, "experience", "name"),
        "schedule": get(v, "schedule", "name"),
        "salary_from": get(v, "salary", "from"),
        "salary_to": get(v, "salary", "to"),
        "currency": get(v, "salary", "currency"),
        "published_at": v.get("published_at"),
        "url": v.get("alternate_url"),
    } for v in items]
    return pd.DataFrame(rows).drop_duplicates("id")


def main():
    queries = [sys.argv[1]] if len(sys.argv) > 1 else ["Аналитик данных", "Data Analyst", "BI аналитик"]
    area = sys.argv[2] if len(sys.argv) > 2 else "40"

    all_items = []
    for q in queries:
        print(f"Запрос «{q}», регион {REGIONS.get(area, area)}")
        all_items.extend(fetch_vacancies(q, area))

    df = to_table(all_items)
    df.to_csv("hh_vacancies.csv", index=False, encoding="utf-8-sig")
    print(f"\nСохранено {len(df)} уникальных вакансий в hh_vacancies.csv")
    if not df.empty:
        print(f"С указанной зарплатой: {df['salary_from'].notna().mean():.0%}")
        print(df["city"].value_counts().head(5).to_string())


if __name__ == "__main__":
    main()
