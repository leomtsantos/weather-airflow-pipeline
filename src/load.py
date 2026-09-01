import logging
import os

import psycopg2


def load_weather(data: dict) -> None:
    logging.info(
        "Iniciando carga dos dados meteorologicos para %s",
        data["city"],
    )

    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        database=os.getenv("POSTGRES_DB", "weather"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", "postgres"),
)
    cursor = conn.cursor()

    cursor.execute(
        """
        INSERT INTO weather_data (
            city,
            temperature,
            humidity,
            wind_speed,
            collected_at
        )
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (city, collected_at) DO NOTHING
        """,
        (
            data["city"],
            data["temperature"],
            data["humidity"],
            data["wind_speed"],
            data["collected_at"],
        ),
    )

    conn.commit()

    cursor.close()
    conn.close()

    logging.info(
        "Dados carregados com sucesso para %s",
        data["city"],
    )