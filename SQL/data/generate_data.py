"""Генерирует синтетический набор данных интернет-магазина за 2024 год.

Данные выдуманные, но с реалистичными закономерностями:
- у каналов привлечения разное удержание (referral лучше всего, ads хуже всего);
- часть пользователей так и не покупает, активность купивших затухает с каждым месяцем;
- в ноябре и декабре заказов больше (сезонность);
- средний чек отличается по странам;
- события сайта (визит → товар → корзина → оформление → покупка) теряют пользователей на каждом шаге.

Запуск: python generate_data.py  →  users.csv, orders.csv, events.csv рядом со скриптом.
Seed фиксирован, поэтому результат всегда одинаковый.
"""

import csv
import math
import random
from datetime import date, datetime, timedelta
from pathlib import Path

random.seed(42)
OUT = Path(__file__).parent

START = date(2024, 1, 1)
END = date(2024, 12, 31)
N_USERS = 2000

CHANNELS = {  # доля пользователей, вероятность заказа в месяц для купивших, вероятность первой покупки
    "organic": (0.35, 0.42, 0.45),
    "ads": (0.30, 0.25, 0.28),
    "social": (0.20, 0.32, 0.38),
    "referral": (0.15, 0.55, 0.62),
}
COUNTRIES = {  # доля пользователей, медиана чека (у.е.)
    "Kazakhstan": (0.55, 42.0),
    "Uzbekistan": (0.30, 30.0),
    "Kyrgyzstan": (0.15, 26.0),
}
SEASON = {11: 1.35, 12: 1.6}  # множитель активности по месяцам


def pick(weights: dict) -> str:
    r, acc = random.random(), 0.0
    for key, (share, *_) in weights.items():
        acc += share
        if r <= acc:
            return key
    return key


def add_months(d: date, n: int) -> date:
    m = d.month - 1 + n
    return date(d.year + m // 12, m % 12 + 1, 1)


def month_days(first: date):
    nxt = add_months(first, 1)
    return [first + timedelta(days=i) for i in range((nxt - first).days)]


def rand_time(d: date) -> datetime:
    # покупки чаще вечером
    hour = min(23, max(8, int(random.gauss(19, 3))))
    return datetime(d.year, d.month, d.day, hour, random.randint(0, 59), random.randint(0, 59))


def session(user_id, start, depth, events):
    """Сессия: события с интервалом 1–6 минут, обрывается на шаге depth."""
    steps = ["visit", "view_product", "add_to_cart", "checkout", "purchase"]
    t = start
    for step in steps[:depth]:
        repeats = random.randint(1, 3) if step == "view_product" else 1
        for _ in range(repeats):
            events.append((user_id, t.strftime("%Y-%m-%d %H:%M:%S"), step))
            t += timedelta(minutes=random.randint(1, 6), seconds=random.randint(0, 59))


users, orders, events = [], [], []

# регистраций больше во втором полугодии
signup_pool = [START + timedelta(days=i) for i in range((END - START).days + 1)]
signup_weights = [1.0 + 0.6 * (d.month - 1) / 11 for d in signup_pool]

for user_id in range(1, N_USERS + 1):
    channel = pick(CHANNELS)
    country = pick(COUNTRIES)
    signup = random.choices(signup_pool, signup_weights)[0]
    users.append((user_id, signup.isoformat(), country, channel))

    base_p, first_p = CHANNELS[channel][1], CHANNELS[channel][2]
    bought = False
    median_check = COUNTRIES[country][1]
    first_month = date(signup.year, signup.month, 1)

    k = 0
    while (month := add_months(first_month, k)) <= END:
        days = [d for d in month_days(month) if signup <= d <= END]
        if not days:
            break
        # в месяц регистрации шанс выше, дальше затухает
        # до первой покупки шанс купить падает каждый месяц, после — затухает медленнее
        if not bought:
            p = first_p * 0.45 ** k
        else:
            p = base_p * math.exp(-0.15 * k)
        p *= SEASON.get(month.month, 1.0)
        n_orders = 0
        if random.random() < min(p, 0.95):
            n_orders = 1 + (random.random() < 0.25) + (random.random() < 0.08)
            bought = True
        for d in sorted(random.sample(days, min(n_orders, len(days)))):
            t = rand_time(d)
            amount = round(random.lognormvariate(math.log(median_check), 0.45), 2)
            status = random.choices(["completed", "cancelled", "refunded"], [0.92, 0.05, 0.03])[0]
            orders.append((None, user_id, t.strftime("%Y-%m-%d %H:%M:%S"), amount, status))
            session(user_id, t - timedelta(minutes=random.randint(8, 25)), 5, events)
        # сессии без покупки
        for _ in range(random.randint(1, 3) if k == 0 or n_orders else random.randint(0, 1)):
            d = random.choice(days)
            depth = random.choices([1, 2, 3, 4], [0.38, 0.40, 0.15, 0.07])[0]
            session(user_id, rand_time(d), depth, events)
        k += 1

orders.sort(key=lambda r: r[2])
orders = [(100001 + i,) + row[1:] for i, row in enumerate(orders)]  # номера по порядку времени
events.sort(key=lambda r: (r[0], r[1]))

for name, header, rows in [
    ("users", ["user_id", "signup_date", "country", "channel"], users),
    ("orders", ["order_id", "user_id", "order_ts", "amount", "status"], orders),
    ("events", ["user_id", "event_ts", "event_type"], events),
]:
    with open(OUT / f"{name}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    print(f"{name}.csv: {len(rows)} строк")
