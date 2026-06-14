import sys
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Agrega el directorio raíz de Airflow al path para importar módulos locales
sys.path.append('/opt/airflow')

# Importación del script de ingesta
from scripts.ingestion import run_ingestion

# -------------------------------------------------------------------------
# Argumentos por defecto del DAG
# -------------------------------------------------------------------------
default_args = {
    'owner': 'uteq_student',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=3),
}

# -------------------------------------------------------------------------
# Definición del DAG principal
# -------------------------------------------------------------------------
with DAG(
    dag_id='elt_ecommerce_pipeline',
    default_args=default_args,
    description='Pipeline automatizado de Ingesta para E-commerce UTEQ',
    schedule_interval=timedelta(days=1),    # Se ejecuta una vez al día
    start_date=datetime(2023, 11, 27),
    catchup=False,                          # No ejecutar corridas históricas
) as dag:

    # Tarea única: Extracción y Carga al Staging
    task_extract_load = PythonOperator(
        task_id='Extract_and_Load',
        python_callable=run_ingestion,
    )

    # Declaración explícita de la tarea en el grafo
    task_extract_load
