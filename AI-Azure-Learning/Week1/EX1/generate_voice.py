import os
import requests

# Определение функции get_voice, которая принимает имя файла в качестве аргумента.
def get_voice(filename):
    # Ключ подписки читается из переменной окружения — не храним секрет в коде.
    subscription_key = os.environ["AZURE_SPEECH_KEY"]
    # Установка URL для сервиса API преобразования текста в речь от Microsoft.
    url = "https://" + "eastus.tts.speech.microsoft.com/cognitiveservices/v1"

    # Определение заголовков для HTTP-запроса к API, включая ключ подписки, тип содержимого и желаемый формат вывода.
    headers = {
        "Ocp-Apim-Subscription-Key": subscription_key,  # Ключ подписки к API для авторизации.
        "Content-Type": "application/ssml+xml",  # Указывает тип содержимого тела запроса.
        "X-Microsoft-OutputFormat": "audio-48khz-192kbitrate-mono-mp3"  # Указывает желаемый аудиоформат вывода.
    }

    # Открытие файла SSML, чтение его строк и объединение их в одну строку.
    with open("pitch.ssml", encoding="utf-8") as file:
        ssml = file.readlines()
    ssml = " ".join(ssml)
    ssml = ssml.encode('utf-8')  # Кодирование строки.

    # Отправка POST-запроса к API с данными SSML и заголовками. В ответе будет содержаться аудиоданные.
    response = requests.post(url=url, data=ssml, headers=headers)

    # Открытие нового файла с указанным именем и расширением .mp3, запись в него аудиоданных.
    with open("{}.mp3".format(filename), "wb") as f:
        f.write(response.content)

# Вызов функции get_voice с именем файла "aigul" для генерации MP3-файла из входных данных SSML.
get_voice("дз")