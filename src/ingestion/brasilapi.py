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

    return {
        "fonte": "brasilapi",
        "ano": ano,
        "url_origem": url,
        "conteudo": response.content,
        "quantidade_registros": len(dados),
        "tamanho_bytes": len(response.content)
    }


if __name__ == "__main__":

    resultado = coletar_feriados(2025)

    print("Fonte:", resultado["fonte"])
    print("Ano:", resultado["ano"])
    print("URL:", resultado["url_origem"])
    print("Registros:", resultado["quantidade_registros"])
    print("Tamanho:", resultado["tamanho_bytes"], "bytes")
    print("Conteúdo:", resultado["conteudo"].decode("utf-8"))










