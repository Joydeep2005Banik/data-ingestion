

from datetime import datetime, timezone

import requests


GDELT_URL = (
    "https://api.gdeltproject.org/api/v2/doc/doc?query=india&mode=artlist&maxrecords=250&format=json"
)

#Gdelt having rate limits resulting in 429. added error handling
def collect() -> list[dict]:
    try:
        response = requests.get(GDELT_URL, timeout=20)
        if response.status_code == 429:
            print("[WARNING] GDELT API rate limit (429 Too Many Requests). Skipping geopolitics collector.")
            return []
        response.raise_for_status()
        payload = response.json()
        articles = payload.get("articles", [])
        return [
            {
                "source": "gdelt",
                "domain": "geopolitics",
                "source_type": "structured_api",
                "external_id": item.get("url"),
                "observed_at": datetime.now(timezone.utc).isoformat(),
                "payload": item,
            }
            for item in articles
        ]
    except requests.exceptions.HTTPError as e:
        print(f"[ERROR] GDELT collector HTTP error: {e}")
        return []
    except Exception as e:
        print(f"[ERROR] GDELT collector unexpected error: {e}")
        return []