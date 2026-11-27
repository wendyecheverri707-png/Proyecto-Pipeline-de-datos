"""DAG manual: pipeline real completo, conciliación SQL y prueba del tablero."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import os
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

ROOT=os.environ['SECOP_PROJECT_ROOT']
with DAG('secop_pipeline',start_date=datetime(2026,11,1,tzinfo=ZoneInfo('America/Bogota')),
         schedule=None,catchup=False,max_active_runs=1,
         default_args={'retries':2,'retry_delay':timedelta(seconds=30)},
         tags=['secop','lambda']) as dag:
    pipeline=BashOperator(task_id='pipeline_completo',cwd=ROOT,
        # El espacio final evita que Airflow trate el comando entero como archivo Jinja .sh.
        bash_command='bash orquestacion/pipeline.sh ')
    servicio=BashOperator(task_id='validar_servicio',cwd=ROOT,
        bash_command='docker compose run --rm -T spark python3 -m tests.verificar_servicio')
    tablero=BashOperator(task_id='validar_tablero',cwd=ROOT,
        bash_command='docker compose run --rm -T spark python3 -m tests.verificar_dashboard')
    pipeline >> servicio >> tablero
