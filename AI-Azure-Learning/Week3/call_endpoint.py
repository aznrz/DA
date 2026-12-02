import urllib.request
import json
import os
import ssl

def allow_self_signed_https(allowed):
    if allowed and not os.environ.get('PYTHONHTTPSVERIFY', '') and getattr(ssl, '_create_unverified_context', None):
        ssl._create_default_https_context = ssl._create_unverified_context

def create_request(text):
    data = {
        "Inputs": {
            "data": [
                {
                    "text": text
                }
            ]
        },
        "GlobalParameters": 1.0
    }
    return data

def send_request(text):
    allow_self_signed_https(True)
    data = create_request(text)
    body = str.encode(json.dumps(create_request(text)))
    url = 'https://deceptive-text-detector.cognitiveservices.azure.com/text/analytics/v3.1-preview.4/entities/recognition/general'
    api_key = 'YOUR_API_KEY'
    headers = {'Content-Type': 'application/json', 'Ocp-Apim-Subscription-Key': api_key}
    req
