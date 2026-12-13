import os

UI_HOST = os.getenv("UI_HOST", "0.0.0.0")
UI_PORT = int(os.getenv("UI_PORT", 3000))

CONTROLLER_URLS = [
    url.strip().rstrip("/")
    for url in os.getenv(
        "CONTROLLER_URLS",
        "http://localhost:8000,http://localhost:8002",
    ).split(",")
    if url.strip()
]

JOURNAL_NODES = [
    url.strip().rstrip("/")
    for url in os.getenv(
        "JOURNAL_NODES",
        "http://localhost:8011,http://localhost:8012,http://localhost:8013",
    ).split(",")
    if url.strip()
]

