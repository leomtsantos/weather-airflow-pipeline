import logging
from datetime import datetime, timezone

import requests


OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"


def extract_weather(
    city: str = "Sao Paulo",
    latitude: float = -23.5505,
    longitude: float = -46.6333,
) -> dict:
    """Consulta o clima atual na Open-Meteo e retorna apenas os campos usados no projeto."""
    logging.info("Iniciando extracao dos dados meteorologicos para %s", city)

    params = {
        "latitude": latitude,
        "longitude": longitude,
        "current": "temperature_2m,relative_humidity_2m,wind_speed_10m",
        "timezone": "UTC",
    }

    response = requests.get(OPEN_METEO_URL, params=params, timeout=10)
    response.raise_for_status()
    payload = response.json()

    current = payload["current"]

    data = {
        "city": city,
        "temperature": current["temperature_2m"],
        "humidity": current["relative_humidity_2m"],
        "wind_speed": current["wind_speed_10m"],
        "collected_at": datetime.now(timezone.utc).isoformat(),
    }

    logging.info("Extracao concluida para %s", city)
    return data


if __name__ == "__main__":
    print(extract_weather())
