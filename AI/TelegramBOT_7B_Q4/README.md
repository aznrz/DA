<div align="center">

# 🤖 AI Mentor Bot

**Локальный ИИ-ассистент для аналитиков данных в Telegram**

![Python](https://img.shields.io/badge/Python-3.10+-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Ollama](https://img.shields.io/badge/Ollama-000000?style=for-the-badge&logo=ollama&logoColor=white)
![Mistral](https://img.shields.io/badge/Mistral%207B-FA520F?style=for-the-badge)
![Telegram](https://img.shields.io/badge/Telegram%20Bot-26A5E4?style=for-the-badge&logo=telegram&logoColor=white)

[⬅ Назад к портфолио](../../README.md)

</div>

---

## 📌 О проекте

Бот работает на вашем компьютере и помогает быстро решать задачи по **Python (Pandas, NumPy)**, **SQL** и **Excel**. Данные никуда не отправляются: модель запускается локально через [Ollama](https://ollama.com/).

## 🚀 Возможности

| | Что умеет |
|:-:|---|
| 🔒 | **Приватность.** Все вычисления идут на вашем железе |
| 🧠 | **Память диалога.** Можно задавать уточняющие вопросы и дорабатывать код по шагам |
| ✂️ | **Короткие ответы.** Системный промпт просит только суть, готовый код или формулу |
| 🧹 | **`/clear`** сбрасывает контекст перед новой задачей |

## 🧠 Почему Mistral 7B

Модель на 7 млрд параметров хорошо пишет код и не требует много ресурсов. На компьютере с **16 ГБ RAM** она работает плавно, и параллельно остаются открыты Power BI, Excel и IDE.

### Квантование

Квантованные модели запускаются на обычном компьютере:

| Уровень | RAM | Когда выбирать |
|---|---|---|
| Q3 (3-bit) | < 8 ГБ | Слабый компьютер, возможны ошибки в синтаксисе |
| **Q4 (4-bit)** | **8–10 ГБ** | **Оптимально, по умолчанию.** Баланс скорости и точности |
| Q8 (8-bit) | 12–16 ГБ | Максимальная точность для сложных задач |

## 🛠 Запуск

**1. Установите Ollama и скачайте модель**

Скачайте Ollama с [ollama.com](https://ollama.com/download), затем:

```bash
ollama pull mistral
```

**2. Установите зависимости**

```bash
pip install -r requirements.txt
```

**3. Создайте `.env` по образцу [.env.example](.env.example)**

```env
TELEGRAM_TOKEN=ваш_токен_от_BotFather
OLLAMA_URL=http://localhost:11434/api/chat
MODEL_NAME=mistral
```

> [!IMPORTANT]
> Файл `.env` добавлен в `.gitignore`. Не публикуйте его: в нём токен бота.

**4. Запустите бота**

```bash
python bot.py
```

## 📂 Файлы

| Файл | Что внутри |
|---|---|
| [bot.py](bot.py) | Код бота и запросы к Ollama API |
| [requirements.txt](requirements.txt) | Зависимости Python |
| [.env.example](.env.example) | Шаблон настроек |
| [.gitignore](.gitignore) | Файлы, которые не попадают в репозиторий |
