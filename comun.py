"""Configuración y utilidades compartidas; rutas relativas al repositorio."""
import hashlib
import json
import os
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

VARIANT = os.getenv('SECOP_VARIANT', '')
if VARIANT not in ('', 'semaforo'):
    raise ValueError('SECOP_VARIANT no soportada')
DATA = Path('data') / 'variantes' / VARIANT if VARIANT else Path('data')
EVID = Path('evidencias') / 'variantes' / VARIANT if VARIANT else Path('evidencias')
API = 'https://www.datos.gov.co/resource/jbjy-vk9h.json'
META = 'https://www.datos.gov.co/api/views/jbjy-vk9h.json'
SOURCE = 'datos.gov.co'
DATASET = 'jbjy-vk9h'
TOPIC = f'secop.{VARIANT}.contracts.raw' if VARIANT else 'secop.contracts.raw'
GROUP = f'secop-{VARIANT}-hdfs' if VARIANT else 'secop-hdfs-consumer'
BOOTSTRAP = os.getenv('KAFKA_BOOTSTRAP', 'kafka:19092')
HDFS = os.getenv('HDFS_URI', 'hdfs://namenode:8020')
LAKE = f'/datalake/variantes/{VARIANT}' if VARIANT else '/datalake'
RAW = LAKE + '/raw/datos.gov.co/jbjy-vk9h'
CURATED = LAKE + '/curated/secop_contracts'
CHECKPOINT = LAKE + '/checkpoints/secop-windows-v1'
MR = LAKE + '/mapreduce/departamentos'
EVENTS = LAKE + '/streaming/eventos_unicos'
PG_SCHEMA = 'secop_' + VARIANT if VARIANT else 'public'


def now():
    return datetime.now(ZoneInfo('America/Bogota'))


def canonical(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def fingerprint(payload):
    return hashlib.sha256(canonical(payload).encode()).hexdigest()


def write_json(path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + '.tmp')
    temp.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str) + '\n', encoding='utf-8')
    temp.replace(path)


def read_json(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def pg():
    import psycopg2
    return psycopg2.connect(connect_timeout=15, options=f'-c search_path={PG_SCHEMA}')


def hdfs_client():
    from hdfs import InsecureClient
    return InsecureClient(os.getenv('HDFS_WEB', 'http://namenode:9870'), user='root', timeout=120)


def department(value):
    # Misma regla para MapReduce y Spark: faltante/vacío, sin normalizar otros valores.
    return value if value else 'SIN_INFORMACION'
