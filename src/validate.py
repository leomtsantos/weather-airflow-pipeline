def validate_weather(data: dict) -> dict:
    required_fields = [
        "city",
        "temperature",
        "humidity",
        "wind_speed",
        "collected_at",
    ]

    for field in required_fields:
        if data.get(field) is None:
            raise ValueError(f"Campo ausente: {field}")

    if not -100 <= float(data["temperature"]) <= 70:
        raise ValueError("Temperatura fora de uma faixa plausivel")

    if not 0 <= float(data["humidity"]) <= 100:
        raise ValueError("Umidade deve estar entre 0 e 100")

    if float(data["wind_speed"]) < 0:
        raise ValueError("Velocidade do vento nao pode ser negativa")

    return data
