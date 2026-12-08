import requests 
from pathlib import Path

base_url = "https://brasilapi.com.br/api/feriados/v1"
TIMEOUT = 30

def coletar_feriados(ano: int):
    url = f"{base_url}/{ano}"
    response = requests.get(url, timeout=TIMEOUT)
    response.raise_for_status()
    dados = response.json()

    if not isinstance(dados, list):
        raise ValueError("Resposta da BrasilAPI inválida")

    for feriado in dados:

        if not isinstance(feriado, dict):
            raise ValueError("Registro inválido")

        if not {"date", "name", "type"}.issubset(feriado):
            raise ValueError("Campos obrigatórios ausentes")

    return response.json()


if __name__ == "__main__":

    resultado = coletar_feriados(2025)

    print(resultado)









