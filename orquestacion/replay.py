"""Prepara republicación explícita conservando exactamente los sobres originales."""
import csv
from comun import *
with (DATA/'antes.csv').open() as f:
    first=next(csv.DictReader(f))
m=read_json(EVID/f"02_ingesta_{first['run_id']}.json")
if m['conteo_nuevos']==0:
    # Permitir repetir make demo conservando todos los estados existentes.
    candidates=[read_json(p) for p in sorted(EVID.glob('02_ingesta_*.json'))]
    candidates=[x for x in candidates if x['conteo_nuevos']>0 and
        x['start_date']==m['start_date'] and x['watermark_nuevo']==m['watermark_nuevo'] and
        all(Path(f).is_file() for f in x['archivos'])]
    if not candidates:
        raise RuntimeError('No hay lote original disponible para republicar; no borrar estados')
    m=candidates[0]
m['run_original']=m['run_id']
m['run_id']='replay-'+now().strftime('%Y%m%dT%H%M%S%f')
m['tipo']='REPUBLICACION_DELIBERADA_SOBRES_ORIGINALES'
write_json(DATA/'replay_manifest.json',m)
