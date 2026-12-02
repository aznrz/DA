import argparse
import os
from pathlib import Path
from typing import Iterable

from azure.ai.textanalytics import TextAnalyticsClient
from azure.core.credentials import AzureKeyCredential
from dotenv import load_dotenv


DEFAULT_DOCUMENT = "Сегодня прекрасный день! Но завтра будет дождь."


def create_client() -> TextAnalyticsClient:
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")

    endpoint = os.environ.get("AZURE_LANGUAGE_ENDPOINT")
    key = os.environ.get("AZURE_LANGUAGE_KEY")

    if not endpoint or not key:
        raise RuntimeError(
            "Set AZURE_LANGUAGE_ENDPOINT and AZURE_LANGUAGE_KEY before running this script."
        )

    return TextAnalyticsClient(
        endpoint=endpoint,
        credential=AzureKeyCredential(key),
    )


def analyze_sentiment(documents: Iterable[str]) -> None:
    client = create_client()
    results = client.analyze_sentiment(documents=list(documents))

    for index, result in enumerate(results, start=1):
        if result.is_error:
            print(f"{index}. error: {result.error}")
            continue

        print(f"{index}. sentiment: {result.sentiment}")
        print(f"   scores: {dict(result.confidence_scores)}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Analyze text sentiment with Azure AI Language.")
    parser.add_argument(
        "text",
        nargs="*",
        help="Text to analyze. If omitted, a default Russian sample is used.",
    )
    args = parser.parse_args()

    document = " ".join(args.text).strip() or DEFAULT_DOCUMENT
    analyze_sentiment([document])


if __name__ == "__main__":
    main()
