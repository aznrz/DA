<div align="center">

# 🎯 Managers Sales Plan

**KPI менеджеров по продажам: выполнение плана, динамика, регионы и партнёры**

![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Power Automate](https://img.shields.io/badge/Power%20Automate-0066FF?style=for-the-badge&logo=powerautomate&logoColor=white)
![SharePoint](https://img.shields.io/badge/SharePoint-0078D4?style=for-the-badge&logo=microsoftsharepoint&logoColor=white)

[⬅ Назад к портфолио](../../README.md) · [📄 PDF-версия отчёта](Managers%20Sales%20Plan%202025.pdf)

</div>

---

## 📌 О проекте

Интерактивный дашборд, который показывает, как менеджеры выполняют план продаж, как меняются продажи во времени и какие регионы и партнёры дают основной вклад.

**Задачи:**
- оценить KPI каждого менеджера;
- сравнить фактические продажи с планом;
- найти лидеров и зоны роста;
- разобрать динамику продаж и сезонность;
- определить вклад регионов и партнёров.

## 🛠 Стек

| Компонент | Инструмент |
|---|---|
| Визуализация и расчёты | Power BI, DAX |
| Трансформация | Power Query (M) |
| База данных | SQL, PostgreSQL |
| Обработка | Python |
| Хранение файлов | SharePoint |
| Автообновление | Power Automate |
| Источники | Excel / CSV |

## 🐍 Пайплайн данных

```
PostgreSQL ─┐
SharePoint ─┼─→ Power Query: очистка и трансформация → модель Power BI → дашборд
Excel/CSV  ─┘                    ↑
                       Power Automate: автообновление
```

## ⚙️ Модель данных

Звёздная схема:

| Таблица | Что внутри |
|---|---|
| `FactSales` | Факт продаж и план |
| `DimDate` | Календарь |
| `DimManager` | Менеджеры |
| `DimLocation` | Регионы |
| `DimPartner` | Партнёры |

## 📏 Метрики

| Метрика | Что показывает |
|---|---|
| **Sales** | Фактические продажи |
| **Plan** | План продаж |
| **KPI (%)** | Процент выполнения плана |
| **To Plan %** | Отклонение от плана, % |
| **Fact − Plan** | Отклонение от плана в деньгах |

## 📈 Визуализации

| Блок | Что смотрим |
|---|---|
| 👨‍💼 Менеджеры | KPI каждого, рейтинг, лидеры и отстающие |
| 📅 Динамика | Sales против Plan по месяцам, сезонность |
| 🗺 Регионы | Продажи по городам, ключевые регионы |
| 🤝 Партнёры | Продажи по партнёрам и направлениям бизнеса |

## 🧮 DAX

<details>
<summary><b>KPI (%)</b> — выполнение плана</summary>

```DAX
KPI (%) =
DIVIDE([Sales], [Plan], 0)
```
</details>
