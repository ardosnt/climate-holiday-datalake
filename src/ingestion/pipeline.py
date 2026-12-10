
from src.ingestion.brasilapi import coletar_feriados
from src.ingestion.openmeteo import coletar_clima
from src.storage.rustfs import salvar_objeto
from src.config import CIDADES, ANOS


def ingerir_feriados(ano: int):

    resultado = coletar_feriados(ano)

    chave = f"original/brasilapi/{ano}.json"

    salvar_objeto(
        bucket="bronze",
        chave=chave,
        conteudo=resultado["conteudo"]
    )

    print(f"Arquivo armazenado: {chave}")


def ingerir_clima(
    cidade: str,
    latitude: float,
    longitude: float,
    ano: int
):

    resultado = coletar_clima(
        cidade,
        latitude,
        longitude,
        ano
    )

    chave = f"original/openmeteo/{cidade.lower()}/{ano}.json"

    salvar_objeto(
        bucket="bronze",
        chave=chave,
        conteudo=resultado["conteudo"]
    )

    print(f"Arquivo armazenado: {chave}")


def executar_ingestao():

    print("===== INGESTÃO BRASILAPI =====")

    for ano in ANOS:

        ingerir_feriados(ano)

    print("===== INGESTÃO OPEN-METEO =====")

    for cidade in CIDADES:

        for ano in ANOS:

            ingerir_clima(
                cidade=cidade["cidade"],
                latitude=cidade["latitude"],
                longitude=cidade["longitude"],
                ano=ano
            )

    print("===== INGESTÃO FINALIZADA =====")


if __name__ == "__main__":

    executar_ingestao()