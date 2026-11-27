"""Reutilización explícita de validación batch si no cambió RAW; no fingir un nuevo job."""
from comun import *
m=read_json(DATA/'pending.json')
for prefix in ['06_calidad_','04_equivalencia_','05_parquet_']:
    source=sorted(EVID.glob(prefix+'*.json'))[-1]
    q=read_json(source)
    if prefix=='06_calidad_' and q['estado']!='PASS': raise RuntimeError('Validación anterior fallida')
    q.update(run_id=m['run_id'],reutilizado_de=str(source),motivo_reutilizacion='Consumidor cero mensajes nuevos: RAW sin cambios, no se ejecutó de nuevo batch')
    write_json(EVID/f"{prefix}{m['run_id']}.json",q)
