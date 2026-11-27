"""Mismo snapshot, namespace independiente y validación del radar semaforizado."""
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
import os
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
ROOT=os.environ['SECOP_PROJECT_ROOT']
with DAG('secop_semaforo',start_date=datetime(2026,11,1,tzinfo=ZoneInfo('America/Bogota')),
         schedule=None,catchup=False,max_active_runs=1,
         default_args={'retries':2,'retry_delay':timedelta(seconds=30)},tags=['secop','semaforo','lambda']) as dag:
    pipeline=BashOperator(task_id='pipeline_completo',cwd=ROOT,bash_command='bash variantes/semaforo/pipeline.sh ')
    servicio=BashOperator(task_id='validar_servicio',cwd=ROOT,bash_command='docker compose run --rm -T -e SECOP_VARIANT=semaforo spark python3 -m tests.verificar_servicio')
    tablero=BashOperator(task_id='validar_tablero',cwd=ROOT,bash_command='docker compose run --rm -T -e SECOP_VARIANT=semaforo spark python3 -m variantes.semaforo.verificar')
    pipeline >> servicio >> tablero
