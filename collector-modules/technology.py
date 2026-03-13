

from datetime import datetime, timezone

import requests


HN_ALGOLIA_URL = "https://hn.algolia.com/api/v1/search?query=india%20technology&tags=story"


def collect(max_records: int = 5) -> list[dict]:
    response = requests.get(HN_ALGOLIA_URL, timeout=20)
    response.raise_for_status()
    payload = response.json()
    hits = payload.get("hits", [])

    records: list[dict] = []
    for item in hits[:max_records]:
        object_id = item.get("objectID")
        records.append(
            {
                "source": "hn_algolia",
                "domain": "technology",
                "source_type": "structured_api",
                "external_id": f"hn-{object_id}",
                "observed_at": datetime.now(timezone.utc).isoformat(),
                "payload": item,
            }
        )

    return records