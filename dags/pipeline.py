import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

default_args = {
    "owner": "eduarda",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
}


def task_ingest_brasilapi(**context):
    from src.config import ANOS
    from src.ingestion.pipeline import ingerir_feriados

    logger.info("Executando ingestao BrasilAPI...")

    for ano in ANOS:
        ingerir_feriados(ano)

    logger.info("Ingestao BrasilAPI finalizada.")


def task_ingest_openmeteo(**context):
    from src.config import CIDADES, ANOS
    from src.ingestion.pipeline import ingerir_clima

    logger.info("Executando ingestao Open-Meteo...")

    for cidade in CIDADES:
        for ano in ANOS:
            ingerir_clima(
                cidade["cidade"],
                cidade["latitude"],
                cidade["longitude"],
                ano,
            )

    logger.info("Ingestao Open-Meteo finalizada.")


def task_transform_silver(**context):
    from src.transformations.conexao_duckdb import conectar_duckdb
    from src.transformations.silver import run

    logger.info("Processando camada Silver...")
    con = conectar_duckdb()
    try:
        resultado = run(con)
        logger.info("Camada Silver finalizada: %s", resultado)
    finally:
        con.close()


def task_transform_gold(**context):
    from src.transformations.conexao_duckdb import conectar_duckdb
    from src.transformations.gold import run

    logger.info("Processando camada Gold...")
    con = conectar_duckdb()
    try:
        resultado = run(con)
        logger.info("Camada Gold finalizada: %s", resultado)
    finally:
        con.close()


with DAG(
    dag_id="climate_holiday_datalake_pipeline",
    description="Orquestracao da pipeline medalhao (Ingestao/Bronze -> Silver -> Gold)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["datalake", "climate", "holidays", "medallion"],
) as dag:

    ingest_brasilapi = PythonOperator(
        task_id="ingest_brasilapi",
        python_callable=task_ingest_brasilapi,
    )

    ingest_openmeteo = PythonOperator(
        task_id="ingest_openmeteo",
        python_callable=task_ingest_openmeteo,
    )

    transform_silver = PythonOperator(
        task_id="transform_silver",
        python_callable=task_transform_silver,
    )

    transform_gold = PythonOperator(
        task_id="transform_gold",
        python_callable=task_transform_gold,
    )

    [ingest_brasilapi, ingest_openmeteo] >> transform_silver >> transform_gold
