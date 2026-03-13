#switched from openweathermap to openmeteo

from datetime import datetime, timezone

import requests


OPEN_METEO_URL = (
    "https://api.open-meteo.com/v1/forecast?latitude=28.6139&longitude=77.2090&current=temperature_2m,wind_speed_10m"
)


def collect() -> list[dict]:
    response = requests.get(OPEN_METEO_URL, timeout=20)
    response.raise_for_status()
    payload = response.json()

    return [
        {
            "source": "openmeteo",
            "domain": "climate",
            "source_type": "structured_api",
            "external_id": f"delhi-current-{payload.get('current', {}).get('time')}",
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "payload": payload,
        }
    ]