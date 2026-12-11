"""
Camada SILVER — limpeza e padronização.

Lê os JSON originais da Bronze (exatamente como vieram das APIs) e grava
duas tabelas limpas, em Parquet, no bucket silver:

    silver/feriados/feriados.parquet        -> 1 linha por feriado
    silver/clima/clima_diario.parquet       -> 1 linha por cidade por dia

O que é feito aqui (Etapa 4 do contexto do projeto):
    - conversão e validação de tipos (texto -> DATE, números -> DOUBLE/INT)
    - padronização dos nomes das colunas (inglês da API -> português)
    - remoção de duplicados
    - tratamento de valores ausentes e fora da faixa física
    - conversão de unidades (insolação: segundos -> horas)
    - organização do clima por cidade e data

Reexecutar é seguro (idempotente): cada execução recria as tabelas inteiras
a partir da Bronze e sobrescreve os mesmos arquivos.

Teste (dentro do container, na raiz /opt/airflow):
    python -m src.transformations.silver
"""

import os

# O projeto roda de dois jeitos: "python -m src...." (cwd = raiz do repo)
# e pelo Airflow (PYTHONPATH = /opt/airflow/src). Este try cobre os dois.
try:
    from src.config import CIDADES
    from src.transformations.conexao_duckdb import conectar_duckdb
except ModuleNotFoundError:
    from config import CIDADES
    from transformations.conexao_duckdb import conectar_duckdb


# Caminhos do data lake (dá para trocar por variável de ambiente em testes)
BRONZE = os.getenv("DATALAKE_BRONZE", "s3://bronze")
SILVER = os.getenv("DATALAKE_SILVER", "s3://silver")

ORIGEM_FERIADOS = f"{BRONZE}/original/brasilapi/*.json"
ORIGEM_CLIMA = f"{BRONZE}/original/openmeteo/*/*.json"

DESTINO_FERIADOS = f"{SILVER}/feriados/feriados.parquet"
DESTINO_CLIMA = f"{SILVER}/clima/clima_diario.parquet"


# ---------------------------------------------------------------------------
# 1. FERIADOS
# ---------------------------------------------------------------------------

def transformar_feriados(con) -> int:
    """
    BrasilAPI manda uma lista: [{"date": "...", "name": "...", "type": "..."}]
    O read_json_auto já transforma cada item da lista em uma linha.
    """

    con.execute(f"""
        CREATE OR REPLACE TABLE feriados AS

        WITH bruto AS (
            SELECT
                CAST(date AS DATE)      AS data,
                TRIM(name)              AS nome_feriado,
                LOWER(TRIM(type))       AS tipo_feriado,
                filename                AS arquivo_origem
            FROM read_json_auto('{ORIGEM_FERIADOS}', filename = true)
            WHERE date IS NOT NULL      -- feriado sem data não serve pra nada
        )

        SELECT
            data,
            CAST(YEAR(data) AS INTEGER) AS ano,
            nome_feriado,
            tipo_feriado,
            arquivo_origem,
            current_timestamp           AS processado_em
        FROM bruto

        -- Remove duplicados: mesmo feriado na mesma data fica 1 vez só
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY data, nome_feriado
            ORDER BY arquivo_origem
        ) = 1

        ORDER BY data
    """)

    return con.execute("SELECT COUNT(*) FROM feriados").fetchone()[0]


# ---------------------------------------------------------------------------
# 2. CLIMA
# ---------------------------------------------------------------------------

def _criar_tabela_cidades(con):
    """
    Tabela auxiliar com cidade, UF e o nome da pasta na Bronze.
    O Eduardo salva cada cidade em original/openmeteo/<cidade.lower()>/,
    então "Maceió" vira a pasta "maceió". É por essa pasta que ligamos o
    arquivo de clima à cidade e ao estado certos.
    """
    con.execute("""
        CREATE OR REPLACE TABLE cidades (
            pasta   VARCHAR,
            cidade  VARCHAR,
            uf      VARCHAR
        )
    """)
    con.executemany(
        "INSERT INTO cidades VALUES (?, ?, ?)",
        [(c["cidade"].lower(), c["cidade"], c["uf"]) for c in CIDADES],
    )


def transformar_clima(con) -> int:
    """
    A Open-Meteo manda os dados em COLUNAS (arrays paralelos):

        "daily": {
            "time":               ["2025-01-01", "2025-01-02", ...],
            "temperature_2m_max": [31.2,         30.8,         ...],
            ...
        }

    O UNNEST "abre" cada array em linhas. Vários UNNEST no mesmo SELECT
    andam juntos: a posição 1 de todos os arrays vira a linha 1, e assim
    por diante. Resultado: 1 linha por dia.
    """

    _criar_tabela_cidades(con)

    # 2.1 Abre os arrays (ainda com nomes e unidades da API)
    con.execute(f"""
        CREATE OR REPLACE TABLE clima_bruto AS
        SELECT
            filename                                AS arquivo_origem,
            -- pega a pasta da cidade: .../openmeteo/<pasta>/2025.json
            regexp_extract(filename, 'openmeteo/([^/]+)/[^/]+$', 1)
                                                    AS pasta,
            UNNEST(daily.time)                      AS data_texto,
            UNNEST(daily.temperature_2m_max)        AS temperature_2m_max,
            UNNEST(daily.temperature_2m_min)        AS temperature_2m_min,
            UNNEST(daily.precipitation_sum)         AS precipitation_sum,
            UNNEST(daily.rain_sum)                  AS rain_sum,
            UNNEST(daily.sunshine_duration)         AS sunshine_duration,
            UNNEST(daily.shortwave_radiation_sum)   AS shortwave_radiation_sum,
            UNNEST(daily.weather_code)              AS weather_code
        FROM read_json_auto('{ORIGEM_CLIMA}', filename = true)
    """)

    # 2.2 Tipa, renomeia, converte unidades, trata valores e tira duplicados
    con.execute("""
        CREATE OR REPLACE TABLE clima_diario AS

        WITH tipado AS (
            SELECT
                c.cidade,
                c.uf,
                CAST(b.data_texto AS DATE)                      AS data,

                -- Valores fora da faixa física viram NULL (dado inválido
                -- não pode entrar na análise como se fosse verdadeiro)
                CASE WHEN b.temperature_2m_max BETWEEN -10 AND 55
                     THEN CAST(b.temperature_2m_max AS DOUBLE) END
                                                                AS temperatura_max,
                CASE WHEN b.temperature_2m_min BETWEEN -10 AND 55
                     THEN CAST(b.temperature_2m_min AS DOUBLE) END
                                                                AS temperatura_min,
                CASE WHEN b.precipitation_sum >= 0
                     THEN CAST(b.precipitation_sum AS DOUBLE) END
                                                                AS precipitacao_mm,
                CASE WHEN b.rain_sum >= 0
                     THEN CAST(b.rain_sum AS DOUBLE) END        AS chuva_mm,

                -- Insolação vem em SEGUNDOS -> convertemos para HORAS
                CASE WHEN b.sunshine_duration BETWEEN 0 AND 86400
                     THEN b.sunshine_duration / 3600.0 END      AS insolacao_horas,

                -- Radiação: MJ/m² por dia (unidade da própria API)
                CASE WHEN b.shortwave_radiation_sum >= 0
                     THEN CAST(b.shortwave_radiation_sum AS DOUBLE) END
                                                                AS radiacao_solar_mj_m2,

                CAST(b.weather_code AS INTEGER)                 AS codigo_clima_wmo,
                b.arquivo_origem
            FROM clima_bruto b
            -- INNER JOIN: arquivo de cidade que não está no config é ignorado
            JOIN cidades c ON b.pasta = c.pasta
            WHERE b.data_texto IS NOT NULL
        )

        SELECT
            cidade,
            uf,
            data,
            CAST(YEAR(data) AS INTEGER)                         AS ano,
            CAST(MONTH(data) AS INTEGER)                        AS mes,
            ROUND(temperatura_max, 1)                           AS temperatura_max,
            ROUND(temperatura_min, 1)                           AS temperatura_min,
            ROUND((temperatura_max + temperatura_min) / 2, 1)   AS temperatura_media,
            ROUND(precipitacao_mm, 1)                           AS precipitacao_mm,
            ROUND(chuva_mm, 1)                                  AS chuva_mm,
            ROUND(insolacao_horas, 2)                           AS insolacao_horas,
            ROUND(radiacao_solar_mj_m2, 2)                      AS radiacao_solar_mj_m2,
            codigo_clima_wmo,
            arquivo_origem,
            current_timestamp                                   AS processado_em
        FROM tipado

        -- Dia sem NENHUMA medição não tem o que analisar: descarta
        WHERE NOT (
            temperatura_max IS NULL AND temperatura_min IS NULL
            AND precipitacao_mm IS NULL AND insolacao_horas IS NULL
        )

        -- Remove duplicados: 1 linha por cidade por dia
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY cidade, data
            ORDER BY arquivo_origem DESC
        ) = 1

        ORDER BY cidade, data
    """)

    con.execute("DROP TABLE clima_bruto")

    return con.execute("SELECT COUNT(*) FROM clima_diario").fetchone()[0]


# ---------------------------------------------------------------------------
# 3. VALIDAÇÕES RÁPIDAS
# ---------------------------------------------------------------------------

def validar(con) -> dict:
    """Checagens de qualidade. Não param o pipeline, só informam."""

    resultado = {}

    resultado["clima_duplicados"] = con.execute("""
        SELECT COUNT(*) FROM (
            SELECT cidade, data FROM clima_diario
            GROUP BY cidade, data HAVING COUNT(*) > 1
        )
    """).fetchone()[0]

    resultado["clima_min_maior_que_max"] = con.execute("""
        SELECT COUNT(*) FROM clima_diario
        WHERE temperatura_min > temperatura_max
    """).fetchone()[0]

    resultado["clima_valores_nulos"] = con.execute("""
        SELECT
            COUNT(*) - COUNT(temperatura_max)
          + COUNT(*) - COUNT(temperatura_min)
          + COUNT(*) - COUNT(precipitacao_mm)
          + COUNT(*) - COUNT(insolacao_horas)
        FROM clima_diario
    """).fetchone()[0]

    resultado["feriados_duplicados"] = con.execute("""
        SELECT COUNT(*) FROM (
            SELECT data, nome_feriado FROM feriados
            GROUP BY data, nome_feriado HAVING COUNT(*) > 1
        )
    """).fetchone()[0]

    return resultado


# ---------------------------------------------------------------------------
# 4. EXECUÇÃO
# ---------------------------------------------------------------------------

def salvar(con):
    """Grava as duas tabelas em Parquet na Silver (sobrescreve)."""
    con.execute(f"COPY feriados     TO '{DESTINO_FERIADOS}' (FORMAT parquet)")
    con.execute(f"COPY clima_diario TO '{DESTINO_CLIMA}'    (FORMAT parquet)")


def run(con=None) -> dict:
    """
    Ponto de entrada da Silver. É esta função que a DAG do Airflow chama.
    Recebe uma conexão opcional (útil para testes locais).
    """
    if con is None:
        con = conectar_duckdb()

    print("===== SILVER: feriados =====")
    qtd_feriados = transformar_feriados(con)
    print(f"{qtd_feriados} feriados")

    print("===== SILVER: clima =====")
    qtd_clima = transformar_clima(con)
    print(f"{qtd_clima} registros de clima (cidade x dia)")

    print("===== SILVER: validações =====")
    checagens = validar(con)
    for nome, valor in checagens.items():
        status = "OK" if valor == 0 else "ATENÇÃO"
        print(f"[{status}] {nome}: {valor}")

    print("===== SILVER: gravando Parquet =====")
    salvar(con)
    print(f"-> {DESTINO_FERIADOS}")
    print(f"-> {DESTINO_CLIMA}")

    return {
        "feriados": qtd_feriados,
        "clima_diario": qtd_clima,
        **checagens,
    }


if __name__ == "__main__":

    con = conectar_duckdb()
    run(con)

    print("\n===== Conferência: dias por cidade e ano =====")
    con.sql(f"""
        SELECT cidade, uf, ano, COUNT(*) AS dias
        FROM read_parquet('{DESTINO_CLIMA}')
        GROUP BY ALL
        ORDER BY cidade, ano
    """).show(max_rows=100)

    print("===== Amostra do clima =====")
    con.sql(f"""
        SELECT cidade, data, temperatura_max, temperatura_min,
               precipitacao_mm, insolacao_horas, codigo_clima_wmo
        FROM read_parquet('{DESTINO_CLIMA}')
        LIMIT 5
    """).show()

    print("===== Feriados =====")
    con.sql(f"""
        SELECT data, nome_feriado, tipo_feriado
        FROM read_parquet('{DESTINO_FERIADOS}')
        WHERE ano = 2025
    """).show()
