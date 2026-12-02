<div align="center">

# ☁️ AI Azure Learning

**Курс Microsoft Azure AI Services: речь, компьютерное зрение, NLP, генеративный ИИ**

![Python](https://img.shields.io/badge/Python-3.10+-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Azure](https://img.shields.io/badge/Azure%20AI%20Services-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Azure OpenAI](https://img.shields.io/badge/Azure%20OpenAI-412991?style=for-the-badge&logo=openai&logoColor=white)
![Jupyter](https://img.shields.io/badge/Jupyter-F37626?style=for-the-badge&logo=jupyter&logoColor=white)
![Claude](https://img.shields.io/badge/Claude%20Code-D97757?style=for-the-badge&logo=anthropic&logoColor=white)

[⬅ Назад к портфолио](../README.md)

</div>

---

## 📌 О проекте

Практические работы по курсу **Azure AI Services** (5 недель) и финальный проект. Каждая неделя посвящена одной области ИИ: синтезу речи и переводу, компьютерному зрению, анализу текста, генеративным моделям.

Когда закончился пробный период Azure, я переписал часть заданий на **Claude Code CLI**. Такие ноутбуки отмечены суффиксом `_claude`. Логика осталась прежней, поменялся только способ вызова модели.

## 🗂 Модули

| Неделя | Область | Что сделано | Технологии |
|:-:|---|---|---|
| [**1**](Week1/) | 🔊 Речь и перевод | Синтез речи по SSML-шаблону в `.mp3`, переводчик текста, голосовой переводчик с распознаванием речи | Speech SDK, Translator API, SSML |
| [**2**](Week2/) | 👁 Компьютерное зрение | Анализ изображений, детекция объектов и лиц, OCR печатного и рукописного текста, разбор чеков и бланков | Computer Vision, Form Recognizer, Pillow |
| [**3**](Week3/) | 💬 Анализ текста | Тональность и opinion mining, извлечение сущностей из медицинских текстов, поиск фейковых отзывов | Text Analytics, NER, Text Analytics for Health |
| [**4**](Week4/) | ✨ Генеративный ИИ | Исправление грамматики, генерация изображений, автосборка презентаций `.pptx` по описанию | Azure OpenAI, GPT-4o, DALL·E 3, python-pptx |
| [**5**](Week5/) | 📦 Данные для классификации | Датасет отзывов Amazon по категориям товаров: 52 тыс. строк для обучения, 17 тыс. для валидации | CSV |

---

## 🏆 Финальный проект: Feedback Triage

> Конвейер, который разбирает отзывы гостей отелей и туроператоров: читает скриншот, переводит, оценивает тональность по аспектам и пишет менеджеру короткую сводку с приоритетом.

**Задача.** Отзывы приходят скриншотами с TripAdvisor и Instagram, письмами на английском и немецком, фотографиями анкет. Ручной разбор одного сообщения занимает 5–15 минут и требует знания языка. Конвейер справляется за 20–40 секунд.

```
 скриншот / текст
        │
        ▼
 ① OCR ─────────────── Computer Vision      → {"source_text", "detected_context"}
        │
        ▼
 ② Перевод на русский ─ Machine Translation  → пропускается, если текст уже на русском
        │
        ▼
 ③ Тональность ──────── NLP / Opinion Mining → "номер" → "грязный", "завтрак" → "вкусный"
        │
        ▼
 ④ Сводка ──────────── Генерация            → тон, плюсы, минусы, приоритет High / Medium / Low
```

| Этап | Аналог в Azure |
|---|---|
| OCR и понимание скриншота | Computer Vision (`analyze_image` + OCR) |
| Перевод | Translator (`/translate`) |
| Тональность + opinion mining | Text Analytics (`analyze_sentiment`, `show_opinion_mining=True`) |
| Сводка для менеджера | Azure OpenAI Chat Completions |

**Инженерные решения**
- Ответ этапа 3 повторяет схему Azure Text Analytics (`sentences` → `mined_opinions` → `target` / `assessments`). Чтобы модель не упрощала вложенный JSON, в промпт добавлен пример «вход → выход» (few-shot)
- Свой парсер `extract_json()` находит первый сбалансированный `{...}`, даже если модель добавила текст до или после JSON
- Промпт передаётся через stdin: на Windows `cmd.exe` обрезает многострочные аргументы
- Модель запускается из временной папки, иначе CLI переходит в агентский режим и начинает читать файлы проекта

**Ограничения:** оценки уверенности у LLM не откалиброваны, как у классификатора Azure, поэтому жёсткие пороги на них ставить рискованно. Координат объектов на изображении нет, но для OCR отзывов они не нужны.

**[→ Подробнее о проекте](Project/)** · [📓 Ноутбук](Project/feedback_triage.ipynb)

---

## 🛠 Запуск

**1. Окружение**

```bash
python -m venv .venv
.venv\Scripts\Activate.ps1      # Windows
source .venv/bin/activate       # Linux / macOS
pip install -r requirements.txt
```

**2. Ключи Azure** для обычных ноутбуков

```bash
cp .env.example .env            # впишите ключи своих ресурсов Azure
```

**3. Claude Code** для ноутбуков `_claude` и финального проекта, ключи API не нужны

```bash
npm install -g @anthropic-ai/claude-code
claude /login
```

Ключи хранятся только в `.env`, а этот файл указан в `.gitignore`.

---

## 📁 Структура

```
AI-Azure-Learning/
├── Week1/      EX1 синтез речи · EX2 переводчик · EX3 голосовой переводчик
├── Week2/      Image Analysis · OCR · Form Recognizer · images/
├── Week3/      sentiment · medical · deceptive-opinion
├── Week4/      grammar · health · emoji · images generator · ppt generator
├── Week5/      amazon_train.csv · amazon_valid.csv
├── Project/    feedback_triage.ipynb · data/ (отзывы EN / DE / RU)
├── .env.example
└── requirements.txt
```

<div align="center">

Исходный репозиторий: [aznrz/AI-Azure-Learning](https://github.com/aznrz/AI-Azure-Learning) · Лицензия [MIT](LICENSE)

</div>
