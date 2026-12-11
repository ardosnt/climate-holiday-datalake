"""
Conexão do DuckDB com o RustFS.

O RustFS fala o mesmo "idioma" do Amazon S3, então o DuckDB conversa com ele
usando a extensão httpfs. Depois de conectar, qualquer arquivo do data lake
pode ser lido como se fosse uma tabela:

    SELECT * FROM read_json_auto('s3://bronze/original/brasilapi/2025.json')

As credenciais vêm das mesmas variáveis de ambiente (.env) que o
src/storage/rustfs.py já usa, para o projeto inteiro ter uma configuração só.

Teste rápido (na raiz do repositório):
    python -m src.transformations.conexao_duckdb
"""

import os
from urllib.parse import urlparse

import duckdb
from dotenv import load_dotenv

load_dotenv()


def _ler_credenciais() -> dict:
    """Lê endpoint e chaves do .env (mesma lógica do rustfs.py)."""

    # Dentro do Docker o docker-compose já define "http://rustfs:9000".
    # Rodando direto no PC (fora do Docker), cai no localhost:9000.
    url = urlparse(os.getenv("AWS_ENDPOINT_URL", "http://localhost:9000"))

    return {
        # O DuckDB quer só "host:porta", sem o "http://"
        "endpoint": url.netloc or url.path,
        "usa_ssl": url.scheme == "https",
        "access_key": (
            os.getenv("AWS_ACCESS_KEY")
            or os.getenv("AWS_ACCESS_KEY_ID")
            or os.environ["RUSTFS_ACCESS_KEY"]
        ),
        "secret_key": (
            os.getenv("AWS_SECRET_ACCESS_KEY")
            or os.environ["RUSTFS_SECRET_KEY"]
        ),
    }


def _sql_texto(valor: str) -> str:
    """Coloca o valor entre aspas simples, escapando aspas internas."""
    return "'" + str(valor).replace("'", "''") + "'"


def conectar_duckdb() -> duckdb.DuckDBPyConnection:
    """
    Cria uma conexão DuckDB (em memória) já autenticada no RustFS.

    Silver, Gold e as consultas analíticas usam esta função.
    """
    cred = _ler_credenciais()

    # Banco em memória: o DuckDB só processa, os dados ficam no RustFS
    con = duckdb.connect()

    # httpfs = extensão que ensina o DuckDB a ler/escrever em s3://
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")

    # SECRET = "login" do DuckDB no RustFS
    con.execute(f"""
        CREATE OR REPLACE SECRET rustfs (
            TYPE s3,
            KEY_ID {_sql_texto(cred["access_key"])},
            SECRET {_sql_texto(cred["secret_key"])},
            ENDPOINT {_sql_texto(cred["endpoint"])},
            URL_STYLE 'path',          -- bucket no caminho (igual ao boto3 do rustfs.py)
            USE_SSL {str(cred["usa_ssl"]).lower()},
            REGION 'us-east-1'         -- o RustFS ignora, mas o protocolo S3 exige
        )
    """)

    return con


if __name__ == "__main__":

    con = conectar_duckdb()

    print("===== 1. Arquivos encontrados na Bronze =====")
    con.sql("""
        SELECT file
        FROM glob('s3://bronze/original/**/*.json')
        ORDER BY file
    """).show(max_rows=100)

    print("===== 2. Feriados de 2025 (BrasilAPI) =====")
    con.sql("""
        SELECT *
        FROM read_json_auto('s3://bronze/original/brasilapi/2025.json')
    """).show()

    print("===== 3. Dias de clima por arquivo (Open-Meteo) =====")
    con.sql("""
        SELECT
            filename           AS arquivo,
            len(daily.time)    AS qtd_dias
        FROM read_json_auto(
            's3://bronze/original/openmeteo/*/*.json',
            filename = true
        )
        ORDER BY arquivo
    """).show(max_rows=100)

    print("Conexão DuckDB <-> RustFS funcionando!")
