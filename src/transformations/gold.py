"""
Camada GOLD — integração clima × feriados e indicadores.

Lê as tabelas limpas da Silver e grava no bucket gold:

    gold/fato_clima_calendario/fato_clima_calendario.parquet
        -> 1 linha por cidade por dia, com calendário (feriado, fim de
           semana, feriado prolongado) + clima + classificação climática
           + cenário potencial

    gold/dim_calendario/dim_calendario.parquet
        -> dimensão: 1 linha por data (dia da semana, feriado, prolongado)

    gold/dim_cidade/dim_cidade.parquet
        -> dimensão: 1 linha por cidade (nome, UF, latitude, longitude)

    gold/indicadores/resumo_cidade_tipo_dia.parquet
        -> médias e proporções por cidade e tipo de dia
           (feriado / fim de semana / dia útil)

    gold/indicadores/limiares_cidade.parquet
        -> percentis usados na classificação de cada cidade
           (para documentar e mostrar na apresentação)

Regras de classificação (Etapa 5 do contexto do projeto):
    Precipitação (limites fixos, índices ETCCDI/OMM e alerta do INMET):
        < 1 mm seco | 1–10 fraca | ≥ 10 forte | ≥ 20 muito forte | ≥ 50 extrema
    Temperatura (percentil da própria cidade, como o índice TX90p):
        dia quente = temperatura_max ≥ P90 da cidade
    Radiação solar (percentil da própria cidade):
        ensolarado = radiação ≥ P75 | nublado = radiação ≤ P25
        (usamos radiação e não insolação: a insolação da Open-Meteo é
        estimada por modelo e satura perto de 12 h nos trópicos, então
        quase não varia entre dias de sol e dias nublados)
    Classificação final, nesta ordem de prioridade:
        1. Chuvoso              (precipitação ≥ 10 mm)
        2. Quente e ensolarado  (dia quente E ensolarado)
        3. Nublado
        4. Agradável            (nenhum dos anteriores)

Modelagem: star schema (Kimball). A fato_clima_calendario é desnormalizada
(já traz cidade e calendário para facilitar as consultas), mas também
publicamos as dimensões para quem quiser o modelo estrela clássico.
Grão da fato: 1 linha = 1 cidade em 1 dia.

Reexecutar é seguro (idempotente): tudo é recalculado a partir da Silver e
os mesmos arquivos são sobrescritos.

Teste (dentro do container, na raiz /opt/airflow):
    python -m src.transformations.gold
"""

import os

try:
    from src.config import CIDADES
    from src.transformations.conexao_duckdb import conectar_duckdb
except ModuleNotFoundError:
    from config import CIDADES
    from transformations.conexao_duckdb import conectar_duckdb


SILVER = os.getenv("DATALAKE_SILVER", "s3://silver")
GOLD = os.getenv("DATALAKE_GOLD", "s3://gold")

ORIGEM_FERIADOS = f"{SILVER}/feriados/feriados.parquet"
ORIGEM_CLIMA = f"{SILVER}/clima/clima_diario.parquet"

DESTINO_FATO = f"{GOLD}/fato_clima_calendario/fato_clima_calendario.parquet"
DESTINO_DIM_CALENDARIO = f"{GOLD}/dim_calendario/dim_calendario.parquet"
DESTINO_DIM_CIDADE = f"{GOLD}/dim_cidade/dim_cidade.parquet"
DESTINO_RESUMO = f"{GOLD}/indicadores/resumo_cidade_tipo_dia.parquet"
DESTINO_LIMIARES = f"{GOLD}/indicadores/limiares_cidade.parquet"


# ---------------------------------------------------------------------------
# 1. CALENDÁRIO (feriado, fim de semana, feriado prolongado)
# ---------------------------------------------------------------------------

def montar_calendario(con) -> int:
    """
    Cria 1 linha por DATA com as informações de calendário.
    Os feriados são nacionais, então o calendário é o mesmo para
    todas as cidades: calculamos uma vez e depois juntamos com o clima.

    FERIADO PROLONGADO = sequência de 3 ou mais dias seguidos de folga
    (sábado, domingo ou feriado) que contém pelo menos um feriado.
    Ex.: Tiradentes numa segunda -> sáb + dom + seg = 3 dias -> prolongado.
    """

    con.execute(f"""
        CREATE OR REPLACE TABLE clima AS
        SELECT * FROM read_parquet('{ORIGEM_CLIMA}')
    """)

    # Se duas comemorações caírem no mesmo dia, junta os nomes
    # (assim o JOIN com o clima nunca duplica linhas)
    con.execute(f"""
        CREATE OR REPLACE TABLE feriados_dia AS
        SELECT
            data,
            string_agg(nome_feriado, ' / ' ORDER BY nome_feriado) AS nome_feriado
        FROM read_parquet('{ORIGEM_FERIADOS}')
        GROUP BY data
    """)

    con.execute("""
        CREATE OR REPLACE TABLE calendario AS

        WITH base AS (
            SELECT
                d.data,
                isodow(d.data)                       AS num_dia_semana, -- 1=seg ... 7=dom
                f.data IS NOT NULL                   AS eh_feriado,
                f.nome_feriado,
                isodow(d.data) IN (6, 7)             AS eh_fim_semana,
                (f.data IS NOT NULL OR isodow(d.data) IN (6, 7)) AS eh_folga
            FROM (SELECT DISTINCT data FROM clima) d
            LEFT JOIN feriados_dia f ON f.data = d.data
        ),

        -- "Ilhas" de dias de folga seguidos: dentro de uma sequência
        -- contínua, (data - posição na sequência) dá sempre o mesmo valor.
        ilhas AS (
            SELECT
                *,
                data - CAST(
                    ROW_NUMBER() OVER (PARTITION BY eh_folga ORDER BY data)
                    AS INTEGER
                ) AS grupo
            FROM base
        ),

        blocos AS (
            SELECT
                grupo,
                COUNT(*)                                 AS dias_folga,
                BOOL_OR(eh_feriado)                      AS tem_feriado,
                string_agg(DISTINCT nome_feriado, ' / ' ORDER BY nome_feriado) AS nomes
            FROM ilhas
            WHERE eh_folga
            GROUP BY grupo
        )

        SELECT
            i.data,
            ['segunda-feira', 'terça-feira', 'quarta-feira', 'quinta-feira',
             'sexta-feira', 'sábado', 'domingo'][i.num_dia_semana]
                                                         AS dia_semana,
            i.eh_fim_semana,
            i.eh_feriado,
            i.nome_feriado,
            CASE
                WHEN i.eh_feriado    THEN 'Feriado'
                WHEN i.eh_fim_semana THEN 'Fim de semana'
                ELSE 'Dia útil'
            END                                          AS tipo_dia,
            COALESCE(b.dias_folga >= 3 AND b.tem_feriado, false)
                                                         AS eh_feriado_prolongado,
            CASE WHEN b.dias_folga >= 3 AND b.tem_feriado
                 THEN b.nomes END                        AS nome_feriado_prolongado,
            CASE WHEN b.dias_folga >= 3 AND b.tem_feriado
                 THEN b.dias_folga END                   AS duracao_prolongado_dias
        FROM ilhas i
        LEFT JOIN blocos b
               ON i.eh_folga AND b.grupo = i.grupo
        ORDER BY i.data
    """)

    return con.execute("SELECT COUNT(*) FROM calendario").fetchone()[0]


# ---------------------------------------------------------------------------
# 2. LIMIARES POR CIDADE (percentis)
# ---------------------------------------------------------------------------

def calcular_limiares(con):
    con.execute("""
        CREATE OR REPLACE TABLE limiares_cidade AS
        SELECT
            cidade,
            ROUND(quantile_cont(temperatura_max, 0.90), 1) AS p90_temperatura_max,
            ROUND(quantile_cont(radiacao_solar_mj_m2, 0.25), 2) AS p25_radiacao_mj_m2,
            ROUND(quantile_cont(radiacao_solar_mj_m2, 0.75), 2) AS p75_radiacao_mj_m2,
            -- só para registro (não usados na classificação, ver docstring)
            ROUND(quantile_cont(insolacao_horas, 0.25), 2) AS p25_insolacao_horas,
            ROUND(quantile_cont(insolacao_horas, 0.75), 2) AS p75_insolacao_horas,
            MIN(data)                                      AS periodo_inicio,
            MAX(data)                                      AS periodo_fim
        FROM clima
        GROUP BY cidade
        ORDER BY cidade
    """)


# ---------------------------------------------------------------------------
# 3. FATO_CLIMA_CALENDARIO
# ---------------------------------------------------------------------------

def montar_fato(con) -> int:
    con.execute("""
        CREATE OR REPLACE TABLE fato_clima_calendario AS

        WITH juntos AS (
            SELECT
                c.data,
                c.cidade,
                c.uf                        AS estado,
                c.ano,
                c.mes,
                cal.dia_semana,
                cal.tipo_dia,
                cal.eh_fim_semana,
                cal.eh_feriado,
                cal.nome_feriado,
                cal.eh_feriado_prolongado,
                cal.nome_feriado_prolongado,
                cal.duracao_prolongado_dias,

                c.temperatura_max,
                c.temperatura_min,
                c.temperatura_media,
                c.precipitacao_mm,
                c.insolacao_horas,
                c.radiacao_solar_mj_m2      AS radiacao_solar,
                c.codigo_clima_wmo,

                c.temperatura_max >= l.p90_temperatura_max AS eh_dia_quente,
                c.radiacao_solar_mj_m2 >= l.p75_radiacao_mj_m2 AS eh_ensolarado,
                c.radiacao_solar_mj_m2 <= l.p25_radiacao_mj_m2 AS eh_nublado
            FROM clima c
            -- LEFT JOIN: mantém TODOS os dias, inclusive os que não são
            -- feriado (sem isso não dá para comparar feriado x dia comum)
            LEFT JOIN calendario      cal ON cal.data   = c.data
            LEFT JOIN limiares_cidade l   ON l.cidade   = c.cidade
        ),

        classificado AS (
            SELECT
                *,

                CASE
                    WHEN precipitacao_mm IS NULL THEN 'Sem dado'
                    WHEN precipitacao_mm >= 50   THEN 'Extrema'
                    WHEN precipitacao_mm >= 20   THEN 'Muito forte'
                    WHEN precipitacao_mm >= 10   THEN 'Forte'
                    WHEN precipitacao_mm >= 1    THEN 'Fraca'
                    ELSE 'Seco'
                END AS classe_precipitacao,

                CASE
                    WHEN precipitacao_mm >= 10           THEN 'Chuvoso'
                    WHEN eh_dia_quente AND eh_ensolarado THEN 'Quente e ensolarado'
                    WHEN eh_nublado                      THEN 'Nublado'
                    WHEN precipitacao_mm IS NULL
                      OR temperatura_max IS NULL
                      OR radiacao_solar IS NULL          THEN 'Indeterminado'
                    ELSE 'Agradável'
                END AS classificacao_climatica
            FROM juntos
        )

        SELECT
            *,
            -- Cenário de POSSÍVEL impacto (hipótese, não previsão de demanda)
            CASE
                WHEN classe_precipitacao IN ('Muito forte', 'Extrema')
                    THEN 'Risco à mobilidade urbana; possível alta no delivery'
                WHEN classificacao_climatica = 'Chuvoso'
                    THEN 'Possível alta no delivery; lazer ao ar livre prejudicado'
                WHEN classificacao_climatica = 'Quente e ensolarado'
                    THEN 'Favorável ao turismo e lazer ao ar livre'
                WHEN classificacao_climatica = 'Nublado'
                    THEN 'Favorável a comércio e lazer em ambientes fechados'
                WHEN classificacao_climatica = 'Agradável'
                    THEN 'Favorável a atividades externas'
                ELSE 'Sem cenário (dados insuficientes)'
            END AS cenario_potencial,
            current_timestamp AS processado_em
        FROM classificado
        ORDER BY cidade, data
    """)

    return con.execute("SELECT COUNT(*) FROM fato_clima_calendario").fetchone()[0]


# ---------------------------------------------------------------------------
# 3b. DIMENSÕES (star schema)
# ---------------------------------------------------------------------------

def montar_dimensoes(con):
    # dim_calendario = o calendário já montado (1 linha por data)
    con.execute("""
        CREATE OR REPLACE TABLE dim_calendario AS
        SELECT
            data,
            CAST(YEAR(data) AS INTEGER)  AS ano,
            CAST(MONTH(data) AS INTEGER) AS mes,
            dia_semana,
            tipo_dia,
            eh_fim_semana,
            eh_feriado,
            nome_feriado,
            eh_feriado_prolongado,
            nome_feriado_prolongado,
            duracao_prolongado_dias
        FROM calendario
        ORDER BY data
    """)

    # dim_cidade = cidades do config que têm dados na fato
    con.execute("""
        CREATE OR REPLACE TABLE dim_cidade (
            cidade    VARCHAR,
            estado    VARCHAR,
            latitude  DOUBLE,
            longitude DOUBLE
        )
    """)
    con.executemany(
        "INSERT INTO dim_cidade VALUES (?, ?, ?, ?)",
        [(c["cidade"], c["uf"], c["latitude"], c["longitude"]) for c in CIDADES],
    )
    con.execute("""
        DELETE FROM dim_cidade
        WHERE cidade NOT IN (SELECT DISTINCT cidade FROM fato_clima_calendario)
    """)


# ---------------------------------------------------------------------------
# 4. INDICADORES AGREGADOS
# ---------------------------------------------------------------------------

def montar_resumo(con):
    con.execute("""
        CREATE OR REPLACE TABLE resumo_cidade_tipo_dia AS
        SELECT
            cidade,
            estado,
            tipo_dia,
            COUNT(*)                                            AS qtd_dias,
            ROUND(AVG(temperatura_max), 1)                      AS temperatura_max_media,
            ROUND(AVG(precipitacao_mm), 2)                      AS precipitacao_media_mm,
            ROUND(100.0 * AVG((precipitacao_mm >= 1)::INT), 1)  AS pct_dias_com_chuva,
            ROUND(100.0 * AVG((precipitacao_mm >= 10)::INT), 1) AS pct_dias_chuva_forte,
            ROUND(AVG(insolacao_horas), 1)                      AS insolacao_media_horas,
            ROUND(AVG(radiacao_solar), 1)                       AS radiacao_media_mj_m2,
            ROUND(100.0 * AVG((classificacao_climatica = 'Quente e ensolarado')::INT), 1)
                                                                AS pct_quente_ensolarado
        FROM fato_clima_calendario
        GROUP BY cidade, estado, tipo_dia
        ORDER BY cidade, tipo_dia
    """)


# ---------------------------------------------------------------------------
# 5. VALIDAÇÕES
# ---------------------------------------------------------------------------

def validar(con) -> dict:
    r = {}

    # O LEFT JOIN não pode criar nem perder linhas
    r["linhas_silver_vs_gold_diferenca"] = con.execute("""
        SELECT (SELECT COUNT(*) FROM clima)
             - (SELECT COUNT(*) FROM fato_clima_calendario)
    """).fetchone()[0]

    r["gold_duplicados"] = con.execute("""
        SELECT COUNT(*) FROM (
            SELECT cidade, data FROM fato_clima_calendario
            GROUP BY cidade, data HAVING COUNT(*) > 1
        )
    """).fetchone()[0]

    # Todo feriado da Silver deve aparecer na Gold (para cada cidade)
    r["feriados_sem_clima"] = con.execute("""
        SELECT COUNT(*) FROM feriados_dia f
        WHERE NOT EXISTS (
            SELECT 1 FROM fato_clima_calendario g WHERE g.data = f.data
        )
    """).fetchone()[0]

    r["cidades_fora_da_dim_cidade"] = con.execute("""
        SELECT COUNT(DISTINCT cidade) FROM fato_clima_calendario
        WHERE cidade NOT IN (SELECT cidade FROM dim_cidade)
    """).fetchone()[0]

    r["dias_indeterminados"] = con.execute("""
        SELECT COUNT(*) FROM fato_clima_calendario
        WHERE classificacao_climatica = 'Indeterminado'
    """).fetchone()[0]

    return r


# ---------------------------------------------------------------------------
# 6. EXECUÇÃO
# ---------------------------------------------------------------------------

def salvar(con):
    con.execute(f"COPY fato_clima_calendario  TO '{DESTINO_FATO}'     (FORMAT parquet)")
    con.execute(f"COPY dim_calendario         TO '{DESTINO_DIM_CALENDARIO}' (FORMAT parquet)")
    con.execute(f"COPY dim_cidade             TO '{DESTINO_DIM_CIDADE}'     (FORMAT parquet)")
    con.execute(f"COPY resumo_cidade_tipo_dia TO '{DESTINO_RESUMO}'   (FORMAT parquet)")
    con.execute(f"COPY limiares_cidade        TO '{DESTINO_LIMIARES}' (FORMAT parquet)")


def run(con=None) -> dict:
    """Ponto de entrada da Gold. É esta função que a DAG do Airflow chama."""
    if con is None:
        con = conectar_duckdb()

    print("===== GOLD: calendário =====")
    qtd_datas = montar_calendario(con)
    print(f"{qtd_datas} datas no calendário")

    print("===== GOLD: limiares por cidade =====")
    calcular_limiares(con)

    print("===== GOLD: fato_clima_calendario =====")
    qtd_fato = montar_fato(con)
    print(f"{qtd_fato} linhas (cidade x dia)")

    print("===== GOLD: dimensões =====")
    montar_dimensoes(con)

    print("===== GOLD: indicadores =====")
    montar_resumo(con)

    print("===== GOLD: validações =====")
    checagens = validar(con)
    for nome, valor in checagens.items():
        status = "OK" if valor == 0 else "ATENÇÃO"
        print(f"[{status}] {nome}: {valor}")

    print("===== GOLD: gravando Parquet =====")
    salvar(con)
    for destino in (DESTINO_FATO, DESTINO_DIM_CALENDARIO, DESTINO_DIM_CIDADE,
                    DESTINO_RESUMO, DESTINO_LIMIARES):
        print(f"-> {destino}")

    return {"fato_clima_calendario": qtd_fato, **checagens}


if __name__ == "__main__":

    con = conectar_duckdb()
    run(con)

    print("\n===== Limiares por cidade (percentis) =====")
    con.sql(f"SELECT * FROM read_parquet('{DESTINO_LIMIARES}')").show()

    print("===== Feriados prolongados de 2025 =====")
    con.sql(f"""
        SELECT DISTINCT data, dia_semana, tipo_dia,
               nome_feriado_prolongado, duracao_prolongado_dias
        FROM read_parquet('{DESTINO_FATO}')
        WHERE eh_feriado_prolongado AND ano = 2025
        ORDER BY data
    """).show(max_rows=60)

    print("===== Distribuição da classificação climática =====")
    con.sql(f"""
        SELECT classificacao_climatica, COUNT(*) AS dias,
               ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct
        FROM read_parquet('{DESTINO_FATO}')
        GROUP BY ALL ORDER BY dias DESC
    """).show()

    print("===== Amostra: feriados em Maceió, 2025 =====")
    con.sql(f"""
        SELECT data, nome_feriado, temperatura_max, precipitacao_mm,
               radiacao_solar, classificacao_climatica
        FROM read_parquet('{DESTINO_FATO}')
        WHERE cidade = 'Maceió' AND ano = 2025 AND eh_feriado
        ORDER BY data
    """).show(max_rows=20)
