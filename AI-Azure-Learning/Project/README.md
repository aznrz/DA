# Финальный проект — Multi-Service Feedback Triage

**Автор:** Назаров Азиз
**Курс:** AI-Learning (Microsoft / Azure AI Services)
**Дата сдачи:** май 2026

---

## Почему не Azure OpenAI, а Claude Code CLI

На курсе мы изучали Azure OpenAI, Azure Cognitive Services (Text Analytics, Computer Vision, Translator, Speech). Я хотел собрать финальный проект на этих же сервисах, но у меня закончился триал Azure, а оплачивать pay-as-you-go ради учебного задания не готов.

Чтобы не терять идею проекта, пересобрал тот же стек на альтернативе: **Claude Code CLI** (мультимодальная модель от Anthropic). У меня уже есть подписка Claude Pro для повседневной работы с кодом, и расход на API-вызовы идёт оттуда же — отдельный биллинг не нужен. Технически это выглядит так: вместо HTTPS-запросов к `*.cognitiveservices.azure.com` я вызываю локальный `claude -p` через `subprocess`. Авторизация — OAuth-токен моей сессии, не API-ключ.

Логика комбинирования сервисов точно такая же, как была бы с Azure. Все функциональности (OCR изображения, перевод, sentiment + opinion mining, suммаризация) — раздельные шаги pipeline, обмениваются через JSON.

---

## Бизнес-проблема, которую решает приложение

Туроператоры и отели в Казахстане работают с международной аудиторией: к туристам из России и стран СНГ всё чаще добавляются гости из ЕС, Турции, Китая, ОАЭ. Обратная связь приходит в разных форматах:

- скриншоты постов на TripAdvisor / Booking / Instagram (картинки JPG/PNG);
- email от англо- и немецкоговорящих клиентов;
- личные сообщения в Telegram/WhatsApp;
- анкеты с ресепшена (фотографии заполненных от руки).

Менеджеру нужно **быстро** понимать:
1. Что вообще написано в скриншоте/документе (если это картинка).
2. О чём говорит клиент, если он пишет не на русском.
3. Общий тон отзыва: хвалит, ругает или смешанно.
4. Какие конкретные аспекты услуги триггерят (номер, завтрак, персонал, локация, цена).
5. Требует ли отзыв срочной реакции.

Без автоматизации это занимает 5–15 минут на одно сообщение, при этом нужен хотя бы английский на уровне B1. Приложение сокращает это до 20–40 секунд и не требует знания иностранных языков от менеджера.

**Потенциал использования:**
- Внутренний админ-инструмент в отелях/туркомпаниях для триажа обратной связи.
- Виджет в существующую CRM (Bitrix24, AmoCRM) для автоматической приоритизации тикетов.
- Daily-digest менеджеру с executive summary за смену.

---

## Какие сервисы скомбинированы

Приложение проходит входной фидбэк через четыре этапа. Три из них — это **три разные AI-области** (Computer Vision, Machine Translation, NLP-классификация), что соответствует требованию задания. Четвёртый — генерация executive summary — бонусный.

| # | Этап | AI-область | Аналог в Azure |
|---|---|---|---|
| 1 | OCR + понимание скриншота | Computer Vision | Azure Computer Vision (`analyze_image` + OCR) |
| 2 | Перевод на русский | Machine Translation | Azure Translator (`/translate`) |
| 3 | Sentiment + Opinion Mining | NLP / Text Analytics | Azure Text Analytics (`analyze_sentiment` с `show_opinion_mining=True`) |
| 4 | Executive Summary (бонус) | NLP / Generation | Azure OpenAI Chat Completions |

### 1. Computer Vision — извлечение текста из скриншота

Принимает абсолютный путь к JPG/PNG, передаёт его в Claude с разрешением `Read` на папку с изображением (`--allowedTools Read --add-dir <folder>`). Возвращает JSON:

```json
{"source_text": "...", "detected_context": "tripadvisor_review|email|instagram|other"}
```

Используется только если на вход подан скриншот. Для текстового фидбэка этап пропускается.

### 2. Machine Translation — перевод на русский

Определяет язык исходного текста и переводит. Если исходник уже на русском — возвращает текст без изменений.

### 3. Sentiment Analysis + Opinion Mining

Самый «нагруженный» этап. Возвращает структуру, повторяющую формат Azure Text Analytics:

```json
{
  "sentiment": "positive|negative|neutral|mixed",
  "confidence_scores": {"positive": 0.0, "neutral": 0.0, "negative": 0.0},
  "sentences": [
    {
      "text": "...",
      "sentiment": "...",
      "confidence_scores": {...},
      "mined_opinions": [
        {
          "target": {"text": "номер", "sentiment": "negative", "confidence_scores": {...}},
          "assessments": [{"text": "грязный", "sentiment": "negative"}]
        }
      ]
    }
  ]
}
```

Чтобы модель не «упрощала» сложную схему, в промпт встроен few-shot пример вход → выход.

### 4. Executive Summary — бонусный этап

Из всех вышеперечисленных артефактов собирает короткий summary для менеджера на 2–4 строки:
- общая тональность одной фразой;
- что хвалят (1–2 пункта);
- что критикуют (1–2 пункта);
- приоритет ответа (high / medium / low) с обоснованием.

---

## Архитектура

```
                  [INPUT: text OR image_path]
                              │
                              ▼
        ┌─────────────────────────────────────┐
        │ if image: extract_text_from_image() │ ← Computer Vision
        └─────────────────────────────────────┘
                              │
                              ▼
        ┌─────────────────────────────────────┐
        │      translate_to_russian()         │ ← Translation
        └─────────────────────────────────────┘
                              │
                              ▼
        ┌─────────────────────────────────────┐
        │      analyze_sentiment()            │ ← Sentiment + Opinion Mining
        └─────────────────────────────────────┘
                              │
                              ▼
        ┌─────────────────────────────────────┐
        │      generate_summary()             │ ← Generation (bonus)
        └─────────────────────────────────────┘
                              │
                              ▼
              [OUTPUT: JSON report + summary]
```

Все четыре функции построены поверх одной общей обёртки `claude_call()` / `claude_vision()`, которая:
- запускает `claude -p` через `subprocess`;
- передаёт пользовательский промпт через **stdin** (важно для многострочных текстов на Windows, иначе `cmd.exe` режет аргументы по `\n`);
- использует `cwd=tempfile.gettempdir()` чтобы Claude не уходил в агентский режим и не пытался «помочь с проектом».

JSON-ответы парсятся через помощник `extract_json()`, который ищет первый сбалансированный `{...}` объект — модели иногда добавляют пояснение до или после JSON.

---

## Файлы проекта

```
Project/
├── README.md                        ← этот файл (отчёт)
├── feedback_triage.ipynb            ← основное приложение (Jupyter notebook)
├── data/
│   ├── sample_review_en.txt         ← пример англоязычного отзыва
│   ├── sample_review_de.txt         ← пример немецкоязычного отзыва
│   └── sample_review_ru.txt         ← пример русскоязычного отзыва (тест translation-skip)
└── screenshots/                     ← скриншоты выполнения (см. ниже)
```

---

## Скриншоты выполнения

В папке `screenshots/` приложены кадры из ноутбука:
- `01_ocr_step.png` — извлечение текста из скриншота отзыва TripAdvisor.
- `02_translation_step.png` — перевод с английского на русский.
- `03_sentiment_full_json.png` — полный JSON sentiment + opinion mining.
- `04_executive_summary.png` — итоговое саммари для менеджера.

> Скриншоты сделаны после рестарта ядра и прогона `Run All` в [feedback_triage.ipynb](feedback_triage.ipynb).

---

## Что не удалось воспроизвести 1:1 vs Azure

- **TTS (озвучка автоответа клиенту).** В Azure это решилось бы Speech SDK. Claude аудио не выдаёт. Оставлено на следующую итерацию: можно подключить `pyttsx3` (оффлайн) или Azure Speech отдельно, если появится подписка.
- **Калиброванные confidence-scores.** У Azure Text Analytics это специально обученный классификатор, его числа близки к настоящим вероятностям. У Claude — это самооценка, цифры выглядят похоже, но в пайплайн с жёстким порогом подставлять стоит осторожно.
- **Bounding boxes для объектов на изображении.** Azure CV возвращает координаты в пикселях, Claude — нет. Для нашего use-case (OCR + понимание контекста скриншота) это не критично, координаты не нужны.

---

## Как запустить

1. **Pre-requisites.** Установлен Node.js (для Claude Code CLI), Python 3.10+, Jupyter в VS Code.
2. **Установка Claude Code:**
   ```
   npm install -g @anthropic-ai/claude-code
   claude /login
   ```
3. **Зависимости Python:**
   ```
   pip install -r requirements.txt
   ```
   (использует `pandas` для отображения, `Pillow` + `matplotlib` для предпросмотра скриншота, ничего экзотического).
4. **Запуск.** Открыть [feedback_triage.ipynb](feedback_triage.ipynb), `Restart Kernel`, `Run All`. Без API-ключей.

---

## Источники

- Вспомогательные функции `claude_call`, `claude_vision`, `extract_json` написаны самостоятельно для курсовых задач Week3–Week4: см. [../Week3/sentiment_claude.ipynb](../Week3/sentiment_claude.ipynb), [../Week2/ImageAnalysis_claude.ipynb](../Week2/ImageAnalysis_claude.ipynb), [../Week4/health_week4_claude.ipynb](../Week4/health_week4_claude.ipynb).
- Архитектурное решение «вызов CLI через stdin + cwd=temp» пришло из отладки на Windows — без stdin многострочные промпты рубятся `cmd.exe` по `\n`, без `cwd=temp` Claude уходит в агентский режим и пытается читать файлы проекта вместо ответа на промпт.
- Схема ответа Sentiment + Opinion Mining сопоставлена со структурой Azure Text Analytics SDK (классы `AnalyzeSentimentResult`, `MinedOpinion`, `TargetSentiment`).
- ChatGPT при написании отчёта и кода не использовался (требование задания).

---

## Что оценивать

| Критерий | Где это видно |
|---|---|
| Обоснование бизнес-потребностей | Раздел «Бизнес-проблема» выше |
| Сложность решения | Pipeline из 4 этапов, парсинг сложной схемы JSON через few-shot, корректная работа на Windows с `.cmd`-шимом |
| Качество отчёта | Этот README + скриншоты + комментарии в коде |
| Креативность | Замена Azure стека на альтернативу через Claude Code CLI без потери функциональности |
| Разнообразие применяемых сервисов | 3 разные AI-области: Computer Vision, Machine Translation, NLP-классификация + бонус Summarization |
