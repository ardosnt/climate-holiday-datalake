
import hashlib

from src.config import CIDADES, ANOS
from src.ingestion.brasilapi import coletar_feriados
from src.ingestion.openmeteo import coletar_clima
from src.storage.rustfs import salvar_objeto
from src.metadata.repository import registrar_carga, atualizar_status


def processar_carga(resultado, chave):

    conteudo = resultado["conteudo"]

    hash_md5 = hashlib.md5(conteudo).hexdigest()

    id_carga = registrar_carga(
        nome_arquivo=chave.split("/")[-1],
        caminho_arquivo=f"bronze/{chave}",
        fonte_origem=resultado["fonte"],
        url_origem=resultado["url_origem"],
        hash_md5=hash_md5,
        tamanho_bytes=resultado["tamanho_bytes"],
        quantidade_registros=resultado["quantidade_registros"],
        camada="bronze",
        status="pendente"
    )

    try:

        salvar_objeto(
            bucket="bronze",
            chave=chave,
            conteudo=conteudo
        )

    except Exception as erro:

        atualizar_status(id_carga, "erro", str(erro))
        raise

    else:

        atualizar_status(id_carga, "sucesso")

        print(f"Carga concluída: {chave} | ID: {id_carga}")


def ingerir_feriados(ano):

    resultado = coletar_feriados(ano)

    chave = f"original/brasilapi/{ano}.json"

    processar_carga(resultado, chave)


def ingerir_clima(cidade, latitude, longitude, ano):

    resultado = coletar_clima(
        cidade,
        latitude,
        longitude,
        ano
    )

    chave = f"original/openmeteo/{cidade.lower()}/{ano}.json"

    processar_carga(resultado, chave)


def executar_ingestao():

    for ano in ANOS:

        ingerir_feriados(ano)

    for cidade in CIDADES:

        for ano in ANOS:

            ingerir_clima(
                cidade["cidade"],
                cidade["latitude"],
                cidade["longitude"],
                ano
            )


if __name__ == "__main__":

    executar_ingestao()
