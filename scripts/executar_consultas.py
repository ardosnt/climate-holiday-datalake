"""
Executa as consultas analíticas (sql/analytics/*.sql) sobre a camada Gold.

Cada tabela da Gold vira uma VIEW com o mesmo nome, então os arquivos .sql
podem usar FROM fato_clima_calendario, dim_calendario etc., sem caminho s3://.

Rodar (dentro do container, na raiz /opt/airflow):
    python scripts/executar_consultas.py           -> todas as perguntas
    python scripts/executar_consultas.py 03        -> só a pergunta 03
"""

import os
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RAIZ))

from src.transformations.conexao_duckdb import conectar_duckdb  # noqa: E402

GOLD = os.getenv("DATALAKE_GOLD", "s3://gold")
PASTA_SQL = RAIZ / "sql" / "analytics"

TABELAS_GOLD = {
    "fato_clima_calendario": f"{GOLD}/fato_clima_calendario/fato_clima_calendario.parquet",
    "dim_calendario": f"{GOLD}/dim_calendario/dim_calendario.parquet",
    "dim_cidade": f"{GOLD}/dim_cidade/dim_cidade.parquet",
    "resumo_cidade_tipo_dia": f"{GOLD}/indicadores/resumo_cidade_tipo_dia.parquet",
    "limiares_cidade": f"{GOLD}/indicadores/limiares_cidade.parquet",
}


def main():
    con = conectar_duckdb()

    for nome, caminho in TABELAS_GOLD.items():
        con.execute(f"CREATE OR REPLACE VIEW {nome} AS SELECT * FROM read_parquet('{caminho}')")

    filtro = sys.argv[1] if len(sys.argv) > 1 else ""
    arquivos = sorted(p for p in PASTA_SQL.glob("*.sql") if p.name.startswith(filtro))

    for arquivo in arquivos:
        sql = arquivo.read_text(encoding="utf-8")
        pergunta = next(
            (linha.lstrip("- ").strip() for linha in sql.splitlines() if linha.startswith("-- Pergunta")),
            arquivo.name,
        )
        print("\n" + "=" * 100)
        print(pergunta)
        print("=" * 100)
        con.sql(sql).show(max_rows=60, max_width=250)


if __name__ == "__main__":
    main()
