"""Paso 1. API Socrata -> JSONL original, manifiesto y estado incremental."""
import os
import sqlite3
import time
from datetime import date, timedelta
from uuid import uuid4
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from comun import *

PENDING = DATA / 'pending.json'


def state():
    DATA.mkdir(parents=True,exist_ok=True)
    db = sqlite3.connect(DATA / 'ingestion_state.sqlite')
    db.execute('CREATE TABLE IF NOT EXISTS seen (event_id TEXT PRIMARY KEY)')
    db.execute('CREATE TABLE IF NOT EXISTS config (key TEXT PRIMARY KEY, value TEXT NOT NULL)')
    return db


def get_config(db, key):
    row = db.execute('SELECT value FROM config WHERE key=?', (key,)).fetchone()
    return row[0] if row else None


def make_envelope(payload, timestamp, run_id):
    return {'fuente': SOURCE, 'dataset': DATASET, 'id_registro': payload.get('id_contrato'),
            'fecha_ingesta': timestamp, 'event_id': fingerprint(payload), 'run_id': run_id,
            'payload': payload}


def session():
    s = requests.Session()
    s.mount('https://', HTTPAdapter(max_retries=Retry(total=5, backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504], allowed_methods=['GET'], respect_retry_after_header=True)))
    if os.getenv('SOCRATA_TOKEN'):
        s.headers['X-App-Token'] = os.environ['SOCRATA_TOKEN']
    return s


def fetch(s, url, params=None):
    print('HTTP GET', url, 'consulta paginada' if params and '$offset' in params else 'metadatos/conteo', flush=True)
    # HTTPAdapter no reintenta cuerpos truncados al consumir response.content.
    for attempt in range(4):
        try:
            response = s.get(url, params=params, timeout=(15, 120))
            response.raise_for_status()
            return response.json()
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout,
                requests.exceptions.ChunkedEncodingError, requests.exceptions.JSONDecodeError) as exc:
            if attempt == 3:
                raise
            print('Reintento de transporte/cuerpo:',type(exc).__name__,attempt+1,flush=True)
            time.sleep(2**attempt)


def extract():
    if PENDING.exists():
        m = read_json(PENDING)
        print('Reanudando lote pendiente:', m['run_id'])
        return m
    with state() as db:
        start = date.fromisoformat(os.getenv('START_DATE', '2026-11-01'))
        upper = date.fromisoformat(os.getenv('CUTOFF_DATE') or now().date().isoformat())
        old_start = get_config(db, 'start_date')
        if old_start and old_start != str(start):
            raise RuntimeError('START_DATE cambió: use un entorno limpio o mantenga la cohorte original')
        last = get_config(db, 'watermark')
        if upper <= start or (last and upper < date.fromisoformat(last)):
            raise ValueError('Corte inválido o anterior a marca de agua')
        lower = max(start, date.fromisoformat(last) - timedelta(days=int(os.getenv('OVERLAP_DAYS', '2')))) if last else start
        ts = now().isoformat(timespec='milliseconds')
        run = now().strftime('%Y%m%dT%H%M%S') + '-' + uuid4().hex[:10]
        folder = DATA / 'raw' / SOURCE / DATASET / f'fecha_ingesta={ts[:10]}' / run
        folder.mkdir(parents=True)
        where = (f"fecha_de_firma >= '{start}T00:00:00' AND fecha_de_firma < '{upper}T00:00:00' "
                 f"AND ((fecha_de_firma >= '{lower}T00:00:00') OR "
                 f"(ultima_actualizacion >= '{lower}T00:00:00' AND ultima_actualizacion < '{upper}T00:00:00'))")
        with session() as s:
            meta = fetch(s, META)
            fields = {c['fieldName']: c.get('dataTypeName') for c in meta['columns']}
            required = {'id_contrato','fecha_de_firma','ultima_actualizacion','departamento','nombre_entidad','valor_del_contrato','modalidad_de_contratacion','estado_contrato','ciudad'}
            if not required <= fields.keys():
                raise RuntimeError(f'Campos faltantes: {required - fields.keys()}')
            write_json(EVID / '01_fuente.json', {'url': API,'dataset': DATASET,'campos': fields,'actualizacion_portal':meta.get('rowsUpdatedAt')})
            counts = fetch(s, API, {'$select':'count(*) AS total,count(id_contrato) AS ids_no_nulos,count(distinct id_contrato) AS ids_unicos','$where':where})[0]
            count = int(counts['total'])
            print('Filas esperadas:', count, 'IDs únicos:', counts['ids_unicos'], flush=True)
            if count != int(counts['ids_no_nulos']) or count != int(counts['ids_unicos']):
                raise RuntimeError(f'ID no único o nulo en la consulta: {counts}')
            if not last and count < 20000:
                raise RuntimeError(f'La cohorte tiene {count} filas; ajuste START_DATE para llegar a 20000')
            page_size = int(os.getenv('PAGE_SIZE', '5000'))
            if not 1 <= page_size <= 50000:
                raise ValueError('PAGE_SIZE fuera de rango')
            offset, fresh, repeated = 0, 0, 0
            files, seen_run = [], set()
            while True:
                params = {'$where':where,'$order':'id_contrato ASC, :id ASC','$limit':page_size,'$offset':offset}
                rows = fetch(s, API, params)
                if not rows:
                    break
                path = folder / f'lote_{len(files):05d}.jsonl'
                kept = 0
                with path.open('w', encoding='utf-8') as out:
                    for payload in rows:
                        event = make_envelope(payload, ts, run)
                        key = event['event_id']
                        if key in seen_run or db.execute('SELECT 1 FROM seen WHERE event_id=?',(key,)).fetchone():
                            repeated += 1
                            continue
                        seen_run.add(key)
                        out.write(canonical(event)+'\n')
                        kept += 1
                if kept:
                    files.append(str(path)); fresh += kept
                else:
                    path.unlink()
                offset += len(rows)
                print(f'API: {offset}/{count}, nuevos: {fresh}', flush=True)
                if len(rows) < page_size:
                    break
            if offset != count:
                raise RuntimeError(f'Fuente cambió durante paginación: esperado {count}, recibido {offset}; reintente')
            count_after = int(fetch(s, API, {'$select':'count(*) AS total','$where':where})[0]['total'])
            if count_after != count:
                raise RuntimeError(f'Fuente cambió durante extracción: {count} -> {count_after}')
        manifest = {'run_id':run,'url':API,'fuente':SOURCE,'dataset':DATASET,'fecha_ingesta':ts,
                    'start_date':str(start),'watermark_anterior':last,'watermark_nuevo':str(upper),
                    'parametros':{'$where':where,'$order':'id_contrato ASC, :id ASC','$limit':page_size},
                    'conteo_api':offset,'conteo_api_final':count_after,'unicidad_api':counts,
                    'conteo_nuevos':fresh,'conteo_ya_vistos':repeated,'archivos':files}
        write_json(folder/'manifest.json', manifest)
        write_json(EVID/f'02_ingesta_{run}.json', manifest)
        write_json(PENDING, manifest)
        return manifest


def commit():
    """Solo se invoca después de publicar y validar todas las capas obligatorias."""
    m = read_json(PENDING)
    with state() as db:
        for filename in m['archivos']:
            with open(filename, encoding='utf-8') as f:
                db.executemany('INSERT OR IGNORE INTO seen VALUES (?)', ((json.loads(line)['event_id'],) for line in f))
        db.executemany('INSERT OR REPLACE INTO config VALUES (?,?)', [('start_date',m['start_date']),('watermark',m['watermark_nuevo'])])
    write_json(EVID / f"06_commit_{m['run_id']}.json", {'estado':'SUCCESS','watermark':m['watermark_nuevo'],'nuevos':m['conteo_nuevos']})
    PENDING.unlink()

if __name__ == '__main__':
    import sys
    if 'commit' in sys.argv: commit()
    else: extract()
