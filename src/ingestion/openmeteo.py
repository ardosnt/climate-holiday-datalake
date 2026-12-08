import requests

BASE_URL = "https://archive-api.open-meteo.com/v1/archive"
TIMEOUT = 60

# Variáveis meteorológicas
VARIAVEIS = [
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
    "rain_sum",
    "sunshine_duration",
    "shortwave_radiation_sum",
    "weather_code"
]


def coletar_clima(
    cidade: str,
    latitude: float,
    longitude: float,
    ano: int,
    timezone: str = "America/Maceio"
) -> dict:

    # Parâmetros da requisição
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": f"{ano}-01-01",
        "end_date": f"{ano}-12-31",
        "daily": ",".join(VARIAVEIS),
        "timezone": timezone
    }

    response = requests.get(
        BASE_URL,
        params=params,
        timeout=TIMEOUT
    )

    response.raise_for_status()
    dados = response.json()

    # Validação da estrutura principal
    if not isinstance(dados, dict):
        raise ValueError("Resposta da Open-Meteo inválida")

    if "daily" not in dados:
        raise ValueError("Dados diários ausentes")

    daily = dados["daily"]

    if not isinstance(daily, dict):
        raise ValueError("Estrutura daily inválida")

    # Validação das datas
    if not isinstance(daily.get("time"), list):
        raise ValueError("Array de datas inválido")

    quantidade = len(daily["time"])

    if quantidade == 0:
        raise ValueError("Nenhum registro encontrado")

    # Validação das variáveis meteorológicas
    for variavel in VARIAVEIS:

        if not isinstance(daily.get(variavel), list):
            raise ValueError(f"Variável inválida: {variavel}")

        if len(daily[variavel]) != quantidade:
            raise ValueError(
                f"Quantidade inconsistente: {variavel}"
            )

    # Retorno padronizado
    return {
        "fonte": "openmeteo",
        "ano": ano,
        "cidade": cidade,
        "latitude": latitude,
        "longitude": longitude,
        "url_origem": response.url,
        "conteudo": response.content,
        "quantidade_registros": quantidade,
        "tamanho_bytes": len(response.content)
    }


# Teste individual
if __name__ == "__main__":

    resultado = coletar_clima(
        cidade="Maceió",
        latitude=-9.6658,
        longitude=-35.7350,
        ano=2025
    )

    print("Fonte:", resultado["fonte"])
    print("Cidade:", resultado["cidade"])
    print("Ano:", resultado["ano"])
    print("URL:", resultado["url_origem"])
    print("Registros:", resultado["quantidade_registros"])
    print("Tamanho:", resultado["tamanho_bytes"], "bytes")

    # Visualizar apenas parte do conteúdo
    print("Conteúdo:", resultado["conteudo"].decode("utf-8")[:1000])
