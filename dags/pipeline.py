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
                ano
            )

    logger.info("Ingestao Open-Meteo finalizada.")


def task_transform_bronze(**context):
    logger.info("Processando camada Bronze...")
    # from transformations.bronze import run
    # run()
    logger.info("Camada Bronze finalizada.")


def task_transform_silver(**context):
    logger.info("Processando camada Silver...")
    # from transformations.silver import run
    # run()
    logger.info("Camada Silver finalizada.")


def task_transform_gold(**context):
    logger.info("Processando camada Gold...")
    # from transformations.gold import run
    # run()
    logger.info("Camada Gold finalizada.")


with DAG(
    dag_id="climate_holiday_datalake_pipeline",
    description="Orquestracao da pipeline medalhao (Ingestao -> Bronze -> Silver -> Gold)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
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

    transform_bronze = PythonOperator(
        task_id="transform_bronze",
        python_callable=task_transform_bronze,
    )

    transform_silver = PythonOperator(
        task_id="transform_silver",
        python_callable=task_transform_silver,
    )

    transform_gold = PythonOperator(
        task_id="transform_gold",
        python_callable=task_transform_gold,
    )

    [ingest_brasilapi, ingest_openmeteo] >> transform_bronze >> transform_silver >> transform_gold
