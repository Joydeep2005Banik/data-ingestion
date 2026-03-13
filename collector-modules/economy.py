

from datetime import datetime, timezone

import requests


WORLD_BANK_URL = (
    "https://api.worldbank.org/v2/country/IND/indicator/NY.GDP.MKTP.KD.ZG?format=json"
)


def collect(max_points: int = 3) -> list[dict]:
    """Fetch GDP growth observations and return raw records for the pipeline."""
    response = requests.get(WORLD_BANK_URL, timeout=20)
    response.raise_for_status()
    payload = response.json()

    series = payload[1] if isinstance(payload, list) and len(payload) > 1 else []
    records: list[dict] = []

    for item in series[:max_points]:
        records.append(
            {
                "source": "worldbank",
                "domain": "economics",
                "source_type": "structured_api",
                "external_id": f"worldbank-gdp-{item.get('date')}",
                "observed_at": datetime.now(timezone.utc).isoformat(),
                "payload": item,
            }
        )

    return records